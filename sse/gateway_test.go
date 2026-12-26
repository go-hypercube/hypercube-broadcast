package sse

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
)

func expectControl(t *testing.T, w *observedWriter, kind, reason string) {
	t.Helper()
	want := string(controlFrame(kind, reason))
	for {
		frame := await(t, w.frames)
		if frame == ": heartbeat\n\n" {
			continue
		}
		if frame != want {
			t.Fatalf("control got %q want %q", frame, want)
		}
		return
	}
}

func TestSSEReauthorizationModes(t *testing.T) {
	for _, mode := range []ReauthorizationMode{ReauthorizeOnConnect, ReauthorizePeriodic, ReauthorizeEveryEvent} {
		t.Run(string(mode), func(t *testing.T) {
			var auth, acl atomic.Int32
			o := policies()
			o.Reauthorization = mode
			o.RecheckInterval = time.Hour
			o.Authenticate = func(context.Context, *http.Request) (Identity, error) {
				auth.Add(1)
				return Identity{Subject: "trusted"}, nil
			}
			o.Authorize = func(context.Context, Identity, string) error { acl.Add(1); return nil }
			f := testkit.NewFanout()
			g := running(t, f, o)
			w := newWriter()
			cancel, done := serve(t, g, w)
			await(t, w.frames)
			for range 2 {
				if err := f.Publish(t.Context(), event()); err != nil {
					t.Fatal(err)
				}
				if frame := await(t, w.frames); !strings.HasPrefix(frame, "event: broadcast\n") {
					t.Fatal(frame)
				}
			}
			want := int32(1)
			if mode == ReauthorizeEveryEvent {
				want = 3
			}
			if auth.Load() != want || acl.Load() != want {
				t.Fatalf("auth=%d acl=%d want=%d", auth.Load(), acl.Load(), want)
			}
			cancel()
			await(t, done)
		})
	}
}

func TestSSEIdleRevocation(t *testing.T) {
	for _, mode := range []ReauthorizationMode{ReauthorizePeriodic, ReauthorizeEveryEvent} {
		t.Run(string(mode), func(t *testing.T) {
			var revoked atomic.Bool
			o := policies()
			o.Reauthorization = mode
			o.RecheckInterval = 5 * time.Millisecond
			o.Authenticate = func(context.Context, *http.Request) (Identity, error) {
				if revoked.Load() {
					return Identity{}, ErrUnauthenticated
				}
				return Identity{Subject: "trusted"}, nil
			}
			g := running(t, testkit.NewFanout(), o)
			w := newWriter()
			_, done := serve(t, g, w)
			await(t, w.frames)
			revoked.Store(true)
			expectControl(t, w, "stream.end", "unauthenticated")
			await(t, done)
		})
	}
}

func TestSSEQueuedEventRevocation(t *testing.T) {
	var revoked atomic.Bool
	o := policies()
	o.Authorize = func(context.Context, Identity, string) error {
		if revoked.Load() {
			return ErrForbidden
		}
		return nil
	}
	f := testkit.NewFanout()
	g := running(t, f, o)
	w := newWriter()
	_, done := serve(t, g, w)
	await(t, w.frames)
	revoked.Store(true)
	if err := f.Publish(t.Context(), event()); err != nil {
		t.Fatal(err)
	}
	expectControl(t, w, "stream.end", "forbidden")
	await(t, done)
}

func TestSSEHeartbeat(t *testing.T) {
	o := policies()
	o.HeartbeatInterval = 5 * time.Millisecond
	g := running(t, testkit.NewFanout(), o)
	w := newWriter()
	cancel, done := serve(t, g, w)
	await(t, w.frames)
	if frame := await(t, w.frames); frame != ": heartbeat\n\n" {
		t.Fatal(frame)
	}
	cancel()
	await(t, done)
}

func TestSSELifetimeExpiry(t *testing.T) {
	o := policies()
	o.MaxConnectionLifetime = 100 * time.Millisecond
	g := running(t, testkit.NewFanout(), o)
	w := newWriter()
	_, done := serve(t, g, w)
	await(t, w.frames)
	await(t, done)
}

func TestSSEIdentityChanged(t *testing.T) {
	var changed atomic.Bool
	o := policies()
	o.Authenticate = func(context.Context, *http.Request) (Identity, error) {
		subject := "trusted"
		if changed.Load() {
			subject = "other"
		}
		return Identity{Subject: subject}, nil
	}
	f := testkit.NewFanout()
	g := running(t, f, o)
	w := newWriter()
	_, done := serve(t, g, w)
	await(t, w.frames)
	changed.Store(true)
	if err := f.Publish(t.Context(), event()); err != nil {
		t.Fatal(err)
	}
	expectControl(t, w, "stream.end", "identity_changed")
	await(t, done)
}

func TestSSEOperationalRecheck(t *testing.T) {
	var failed atomic.Bool
	o := policies()
	o.Authenticate = func(context.Context, *http.Request) (Identity, error) {
		if failed.Load() {
			return Identity{}, errors.Join(broadcast.ErrUnavailable, ErrForbidden)
		}
		return Identity{Subject: "trusted"}, nil
	}
	f := testkit.NewFanout()
	g := running(t, f, o)
	w := newWriter()
	_, done := serve(t, g, w)
	await(t, w.frames)
	failed.Store(true)
	if err := f.Publish(t.Context(), event()); err != nil {
		t.Fatal(err)
	}
	expectControl(t, w, "stream.end", "recheck_failed")
	await(t, done)
}
