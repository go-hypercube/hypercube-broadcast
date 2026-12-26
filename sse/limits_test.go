package sse

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
)

func serveSubject(t *testing.T, g *Gateway, w http.ResponseWriter, subject string) (context.CancelFunc, <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	r := httptest.NewRequest("GET", "/events?channel=orders.42", nil).WithContext(ctx)
	r.Header.Set("Test-Subject", subject)
	done := make(chan struct{})
	go func() { defer close(done); g.ServeHTTP(w, r) }()
	t.Cleanup(func() { cancel(); await(t, done) })
	return cancel, done
}

func TestSSEConnectionAndIdentityLimits(t *testing.T) {
	for _, global := range []bool{false, true} {
		name := "identity"
		if global {
			name = "global"
		}
		t.Run(name, func(t *testing.T) {
			o := policies()
			if global {
				o.MaxConnections = 1
			} else {
				o.MaxConnectionsPerIdentity = 1
			}
			g := running(t, testkit.NewFanout(), o)
			w := newWriter()
			cancel, done := serve(t, g, w)
			await(t, w.frames)
			if p := probe(t, g, "HEAD", "/events?channel=orders.42", ""); p.Code != 503 {
				t.Fatal(p.Code)
			}
			cancel()
			await(t, done)
			if p := probe(t, g, "HEAD", "/events?channel=orders.42", ""); p.Code != 204 {
				t.Fatalf("capacity not released: %d", p.Code)
			}
		})
	}
}

func TestSSEPendingAdmissionCountsAgainstGlobalLimit(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	o := policies()
	o.MaxConnections = 1
	o.Authenticate = func(ctx context.Context, _ *http.Request) (Identity, error) {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
			return Identity{}, ctx.Err()
		}
		return Identity{Subject: "trusted"}, nil
	}
	g := running(t, testkit.NewFanout(), o)
	w := newWriter()
	cancel, done := serve(t, g, w)
	await(t, entered)
	if p := probe(t, g, "HEAD", "/events?channel=orders.42", ""); p.Code != 503 {
		t.Fatal(p.Code)
	}
	close(release)
	await(t, w.frames)
	cancel()
	await(t, done)
}

func TestSSEChannelAndURLLimits(t *testing.T) {
	o := policies()
	o.MaxActiveChannels = 1
	o.MaxChannelsPerConnection = 1
	o.MaxURLBytes = 128
	f := testkit.NewFanout()
	g := running(t, f, o)
	w := newWriter()
	cancel, done := serve(t, g, w)
	await(t, w.frames)
	for _, tc := range []struct {
		url  string
		code int
	}{{"/events?channel=other", 503}, {"/events?channel=orders.42&channel=orders.42", 400}, {"/events?channel=" + strings.Repeat("a", 130), 414}} {
		if p := probe(t, g, "HEAD", tc.url, ""); p.Code != tc.code {
			t.Fatalf("%q: %d", tc.url, p.Code)
		}
	}
	if len(f.History()) != 1 {
		t.Fatal("failed probes changed subscriptions")
	}
	cancel()
	await(t, done)
}

func TestSSESlowClientDoesNotBlockFastClient(t *testing.T) {
	entered := make(chan struct{})
	var slowChecks atomic.Int32
	o := policies()
	o.ClientBufferEvents = 2
	o.Authenticate = func(ctx context.Context, r *http.Request) (Identity, error) {
		id := r.Header.Get("Test-Subject")
		if id == "slow" && slowChecks.Add(1) == 2 {
			close(entered)
			<-ctx.Done()
		}
		return Identity{Subject: id}, nil
	}
	f := testkit.NewFanout()
	g := running(t, f, o)
	slow, fast := newWriter(), newWriter()
	_, slowDone := serveSubject(t, g, slow, "slow")
	fastCancel, fastDone := serveSubject(t, g, fast, "fast")
	await(t, slow.frames)
	await(t, fast.frames)
	for i := range 4 {
		if err := f.Publish(t.Context(), event()); err != nil {
			t.Fatal(err)
		}
		if got := await(t, fast.frames); !strings.HasPrefix(got, "event: broadcast\n") {
			t.Fatal(got)
		}
		if i == 0 {
			await(t, entered)
		}
	}
	expectControl(t, slow, "stream.reset", "slow_consumer")
	await(t, slowDone)
	fastCancel()
	await(t, fastDone)
}

func TestSSEContinuousEventsCannotStarveRechecks(t *testing.T) {
	var denied atomic.Bool
	checked := make(chan struct{}, 1)
	o := policies()
	o.Reauthorization = ReauthorizePeriodic
	o.RecheckInterval = 5 * time.Millisecond
	o.Authorize = func(context.Context, Identity, string) error {
		if denied.Load() {
			select {
			case checked <- struct{}{}:
			default:
			}
			return ErrForbidden
		}
		return nil
	}
	f := testkit.NewFanout()
	g := running(t, f, o)
	w := newWriter()
	_, done := serve(t, g, w)
	await(t, w.frames)
	denied.Store(true)
	for {
		if err := f.Publish(t.Context(), event()); err != nil {
			t.Fatal(err)
		}
		frame := await(t, w.frames)
		if frame == string(controlFrame("stream.end", "forbidden")) {
			break
		}
		if !strings.HasPrefix(frame, "event: broadcast\n") {
			t.Fatalf("%q", frame)
		}
	}
	await(t, checked)
	await(t, done)
}
