package sse

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
)

func TestSSEBackendResetAndClose(t *testing.T) {
	f := testkit.NewFanout()
	g := running(t, f, policies())
	w := newWriter()
	_, done := serve(t, g, w)
	await(t, w.frames)
	f.Latest().Fail(broadcast.ErrUnavailable)
	expectControl(t, w, "stream.reset", "backend_unavailable")
	await(t, done)
	if err := g.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := g.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestSSEResetWhenDataQueueFull(t *testing.T) {
	for _, bytes := range []bool{false, true} {
		name := "events"
		if bytes {
			name = "bytes"
		}
		t.Run(name, func(t *testing.T) {
			entered := make(chan struct{})
			var calls atomic.Int32
			o := policies()
			o.ClientBufferEvents = 1
			if bytes {
				o.MaxEventBytes = 1024
				o.ClientBufferBytes = 1024
				o.ClientBufferEvents = 20
			}
			o.Authenticate = func(ctx context.Context, _ *http.Request) (Identity, error) {
				if calls.Add(1) == 2 {
					close(entered)
					<-ctx.Done()
				}
				return Identity{Subject: "trusted"}, nil
			}
			f := testkit.NewFanout()
			g := running(t, f, o)
			w := newWriter()
			_, done := serve(t, g, w)
			await(t, w.frames)
			e := event()
			if bytes {
				e.Data = []byte(`{"padding":"` + strings.Repeat("x", 700) + `"}`)
			}
			if err := f.Publish(t.Context(), e); err != nil {
				t.Fatal(err)
			}
			await(t, entered)
			for range 2 {
				if err := f.Publish(t.Context(), e); err != nil {
					t.Fatal(err)
				}
			}
			expectControl(t, w, "stream.reset", "slow_consumer")
			await(t, done)
		})
	}
}

func TestSSEAdmissionDuringRecovery(t *testing.T) {
	f := testkit.NewFanout()
	restore := make(chan struct{})
	opening := make(chan struct{}, 1)
	var opens, auth atomic.Int32
	f.BeforeOpen = func(ctx context.Context) error {
		if opens.Add(1) > 1 {
			select {
			case opening <- struct{}{}:
			default:
			}
			select {
			case <-restore:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	o := policies()
	o.ReconnectMinDelay = time.Millisecond
	o.ReconnectMaxDelay = time.Millisecond
	o.Authenticate = func(context.Context, *http.Request) (Identity, error) {
		auth.Add(1)
		return Identity{Subject: "trusted"}, nil
	}
	ready := make(chan struct{}, 2)
	o.OnHealth = func(_ context.Context, h Health) {
		if h.State == HealthConnected {
			ready <- struct{}{}
		}
	}
	g := running(t, f, o)
	await(t, ready)
	w := newWriter()
	_, done := serve(t, g, w)
	await(t, w.frames)
	f.Latest().Fail(broadcast.ErrUnavailable)
	expectControl(t, w, "stream.reset", "backend_unavailable")
	await(t, done)
	await(t, opening)
	before := auth.Load()
	p := probe(t, g, "HEAD", "/events?channel=orders.42", "")
	if p.Code != 503 || auth.Load() != before+1 || p.Header().Get("Retry-After") == "" {
		t.Fatalf("%d calls=%d", p.Code, auth.Load())
	}
	close(restore)
	await(t, ready)
	p = probe(t, g, "HEAD", "/events?channel=orders.42", "")
	if p.Code != 204 {
		t.Fatal(p.Code)
	}
	w2 := newWriter()
	cancel, done2 := serve(t, g, w2)
	await(t, w2.frames)
	if err := f.Publish(t.Context(), event()); err != nil {
		t.Fatal(err)
	}
	if got := await(t, w2.frames); !strings.HasPrefix(got, "event: broadcast\n") {
		t.Fatal(got)
	}
	cancel()
	await(t, done2)
}

func TestSSEFailedSubscribeNeverReady(t *testing.T) {
	f := testkit.NewFanout()
	f.BeforeChange = func(context.Context, testkit.Change) error { return broadcast.ErrRejected }
	g := running(t, f, policies())
	w := newWriter()
	g.ServeHTTP(w, httptest.NewRequest("GET", "/events?channel=orders.42", nil))
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.code != 503 || len(w.frames) != 0 {
		t.Fatalf("code=%d ready frames=%d", w.code, len(w.frames))
	}
}

func TestSSEInvalidBackendEvent(t *testing.T) {
	for _, large := range []bool{false, true} {
		name := "invalid"
		if large {
			name = "oversize"
		}
		t.Run(name, func(t *testing.T) {
			f := testkit.NewFanout()
			o := policies()
			o.MaxEventBytes = 256
			g := running(t, f, o)
			w := newWriter()
			_, done := serve(t, g, w)
			await(t, w.frames)
			e := event()
			if large {
				e.Data = []byte(`"` + strings.Repeat("x", 300) + `"`)
			} else {
				e.Name = "bad\nname"
			}
			if err := f.Latest().Emit(t.Context(), e); err != nil {
				t.Fatal(err)
			}
			expectControl(t, w, "stream.reset", "invalid_backend_event")
			await(t, done)
		})
	}
}

func TestSSEQueuedGapRetainsInvalidBackendCause(t *testing.T) {
	entered := make(chan struct{})
	var calls atomic.Int32
	o := policies()
	o.Authenticate = func(ctx context.Context, _ *http.Request) (Identity, error) {
		if calls.Add(1) == 2 {
			close(entered)
			<-ctx.Done()
		}
		return Identity{Subject: "trusted"}, nil
	}
	f := testkit.NewFanout()
	g := running(t, f, o)
	w := newWriter()
	_, done := serve(t, g, w)
	await(t, w.frames)
	if err := f.Publish(t.Context(), event()); err != nil {
		t.Fatal(err)
	}
	await(t, entered)
	for range 2 {
		if err := f.Publish(t.Context(), event()); err != nil {
			t.Fatal(err)
		}
	}
	bad := event()
	bad.Name = "invalid\nname"
	if err := f.Latest().Emit(t.Context(), bad); err != nil {
		t.Fatal(err)
	}
	expectControl(t, w, "stream.reset", "invalid_backend_event")
	await(t, done)
}
