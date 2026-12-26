package gateway

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
	"github.com/go-hypercube/hypercube-broadcast/stream"
)

func makeDue(c *Client) {
	c.mu.Lock()
	c.lastCheck = time.Now().Add(-2 * c.engine.options.RecheckInterval)
	c.mu.Unlock()
}

func TestRevocationModes(t *testing.T) {
	for _, mode := range []stream.ReauthorizationMode{stream.ReauthorizeOnConnect, stream.ReauthorizePeriodic, stream.ReauthorizeEveryEvent} {
		t.Run(string(mode), func(t *testing.T) {
			var revoked atomic.Bool
			var auth, authorize atomic.Int32
			b := testkit.NewFanout()
			o := policies()
			o.Reauthorization = mode
			o.Authenticate = func(context.Context, *http.Request) (stream.Identity, error) {
				auth.Add(1)
				return stream.Identity{Subject: "trusted", Value: revoked.Load()}, nil
			}
			o.Authorize = func(context.Context, stream.Identity, string) error {
				authorize.Add(1)
				if revoked.Load() {
					return stream.ErrForbidden
				}
				return nil
			}
			e := running(t, b, o)
			c := admit(t, e, "room:1")
			revoked.Store(true)
			event := event("room:1")
			_, err := c.Check(t.Context(), &event)
			if mode == stream.ReauthorizeEveryEvent {
				if !errors.Is(err, stream.ErrForbidden) {
					t.Fatal("per-event revocation bypassed", err)
				}
			} else {
				if err != nil || auth.Load() != 1 || authorize.Load() != 1 {
					t.Fatal("mode refreshed before due time", err, auth.Load(), authorize.Load())
				}
			}
			if mode == stream.ReauthorizePeriodic {
				makeDue(c)
				if _, err = c.Check(t.Context(), nil); !errors.Is(err, stream.ErrForbidden) {
					t.Fatal("periodic revocation bypassed", err)
				}
			}
		})
	}
}

func TestIdleRecheck(t *testing.T) {
	for _, mode := range []stream.ReauthorizationMode{stream.ReauthorizePeriodic, stream.ReauthorizeEveryEvent} {
		t.Run(string(mode), func(t *testing.T) {
			var version, auth, authorize atomic.Int32
			b := testkit.NewFanout()
			o := policies()
			o.Reauthorization = mode
			o.Authenticate = func(context.Context, *http.Request) (stream.Identity, error) {
				auth.Add(1)
				return stream.Identity{Subject: "trusted", Value: version.Load()}, nil
			}
			o.Authorize = func(context.Context, stream.Identity, string) error { authorize.Add(1); return nil }
			e := running(t, b, o)
			c := admit(t, e, "room:1", "room:2")
			version.Store(1)
			makeDue(c)
			id, err := c.Check(t.Context(), nil)
			if err != nil || id.Value != int32(1) || auth.Load() != 2 || authorize.Load() != 4 {
				t.Fatal("idle batch did not reload identity/all channels", id, err, auth.Load(), authorize.Load())
			}
			if _, err = c.Check(t.Context(), nil); err != nil || auth.Load() != 2 {
				t.Fatal("idle callback ran again before due", err)
			}
		})
	}
}

func TestQueuedEventsRechecked(t *testing.T) {
	var revoked atomic.Bool
	var checks atomic.Int32
	b := testkit.NewFanout()
	o := policies()
	o.Authorize = func(_ context.Context, _ stream.Identity, ch string) error {
		if ch == "room:1" {
			checks.Add(1)
			if revoked.Load() {
				return stream.ErrForbidden
			}
		}
		return nil
	}
	e := running(t, b, o)
	c := admit(t, e, "room:1")
	marker := admit(t, e, "room:2")
	for _, ch := range []string{"room:1", "room:1", "room:2"} {
		if err := b.Publish(t.Context(), event(ch)); err != nil {
			t.Fatal(err)
		}
	}
	_ = next(t, marker)
	first := next(t, c)
	if _, err := c.Check(t.Context(), &first); err != nil {
		t.Fatal(err)
	}
	revoked.Store(true)
	second := next(t, c)
	if _, err := c.Check(t.Context(), &second); !errors.Is(err, stream.ErrForbidden) {
		t.Fatal("queued event reused previous permission", err)
	}
	if checks.Load() != 3 {
		t.Fatal("expected admission plus one check for each event", checks.Load())
	}
	if _, err := c.Next(t.Context()); !errors.Is(err, stream.ErrForbidden) {
		t.Fatal("denial did not take terminal priority", err)
	}
}

func TestSubjectChangeEndsClient(t *testing.T) {
	var changed atomic.Bool
	b := testkit.NewFanout()
	o := policies()
	o.Authenticate = func(context.Context, *http.Request) (stream.Identity, error) {
		subject := "trusted"
		if changed.Load() {
			subject = "other"
		}
		return stream.Identity{Subject: subject}, nil
	}
	e := running(t, b, o)
	c := admit(t, e, "room:1")
	changed.Store(true)
	event := event("room:1")
	if _, err := c.Check(t.Context(), &event); !errors.Is(err, stream.ErrUnauthenticated) {
		t.Fatal("subject substitution accepted", err)
	}
	if _, err := c.Next(t.Context()); !errors.Is(err, stream.ErrUnauthenticated) {
		t.Fatal("subject change left client active", err)
	}
}

func TestCallbackPanicAndDeadline(t *testing.T) {
	for _, panicCase := range []bool{false, true} {
		t.Run(map[bool]string{false: "deadline", true: "panic"}[panicCase], func(t *testing.T) {
			var phase atomic.Bool
			private := errors.New("private password and channel")
			b := testkit.NewFanout()
			o := policies()
			o.CallbackTimeout = 10 * time.Millisecond
			o.Authenticate = func(ctx context.Context, _ *http.Request) (stream.Identity, error) {
				if phase.Load() {
					if panicCase {
						panic(private)
					}
					<-ctx.Done()
					return stream.Identity{}, ctx.Err()
				}
				return stream.Identity{Subject: "trusted"}, nil
			}
			e := running(t, b, o)
			c := admit(t, e, "room:1")
			phase.Store(true)
			event := event("room:1")
			_, err := c.Check(t.Context(), &event)
			if !errors.Is(err, broadcast.ErrUnavailable) {
				t.Fatal(err)
			}
			if panicCase && !errors.Is(err, private) || !panicCase && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("callback cause lost", err)
			}
			if strings.Contains(fmt.Sprintf("%+v", err), "private") {
				t.Fatal("callback error leaked", err)
			}
			if _, err = c.Next(t.Context()); err == nil {
				t.Fatal("callback failure left client active")
			}
		})
	}
}

func TestCallbacksSerialWithinClient(t *testing.T) {
	var phase, overlap atomic.Bool
	var active atomic.Int32
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	b := testkit.NewFanout()
	o := policies()
	o.Authenticate = func(context.Context, *http.Request) (stream.Identity, error) {
		if phase.Load() {
			if active.Add(1) != 1 {
				overlap.Store(true)
			}
			entered <- struct{}{}
			<-release
			active.Add(-1)
		}
		return stream.Identity{Subject: "trusted"}, nil
	}
	e := running(t, b, o)
	c := admit(t, e, "room:1")
	phase.Store(true)
	event := event("room:1")
	result := make(chan error, 2)
	go func() { _, err := c.Check(t.Context(), &event); result <- err }()
	<-entered
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	second := make(chan error, 1)
	go func() { _, err := c.Check(ctx, &event); second <- err }()
	select {
	case err := <-second:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Error("queued policy did not wait under its budget", err)
		}
	case <-time.After(time.Second):
		t.Fatal("second callback entered instead of waiting for the first")
	}
	select {
	case <-entered:
		t.Error("second callback entered while first was active")
	default:
	}
	unblock()
	if err := <-result; err == nil {
		t.Fatal("timed-out policy left a pending callback successful")
	}
	if overlap.Load() {
		t.Fatal("callbacks overlapped within a client")
	}
}

func TestCallbacksConcurrentAcrossClients(t *testing.T) {
	var phase atomic.Bool
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	b := testkit.NewFanout()
	o := policies()
	o.Authenticate = func(ctx context.Context, _ *http.Request) (stream.Identity, error) {
		if phase.Load() {
			entered <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
				return stream.Identity{}, ctx.Err()
			}
		}
		return stream.Identity{Subject: "trusted"}, nil
	}
	e := running(t, b, o)
	a := admit(t, e, "room:1")
	c := admit(t, e, "room:1")
	phase.Store(true)
	event := event("room:1")
	result := make(chan error, 2)
	for _, client := range []*Client{a, c} {
		go func() { _, err := client.Check(t.Context(), &event); result <- err }()
	}
	for range 2 {
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("independent clients serialized on one callback lock")
		}
	}
	unblock()
	for range 2 {
		if err := <-result; err != nil {
			t.Fatal(err)
		}
	}
}

func TestCommandAuthenticationIndependentOfBroadcastMode(t *testing.T) {
	var version, auth, authorize atomic.Int32
	b := testkit.NewFanout()
	o := policies()
	o.Reauthorization = stream.ReauthorizeOnConnect
	o.Authenticate = func(context.Context, *http.Request) (stream.Identity, error) {
		auth.Add(1)
		return stream.Identity{Subject: "trusted", Value: version.Load()}, nil
	}
	o.Authorize = func(context.Context, stream.Identity, string) error { authorize.Add(1); return nil }
	e := running(t, b, o)
	c := admit(t, e, "room:1")
	version.Store(1)
	event := event("room:1")
	if id, err := c.Check(t.Context(), &event); err != nil || id.Value != int32(0) {
		t.Fatal("on-connect delivery unexpectedly refreshed", id, err)
	}
	id, err := c.AuthenticateCommand(t.Context())
	if err != nil || id.Value != int32(1) || auth.Load() != 2 || authorize.Load() != 1 {
		t.Fatal("command reused broadcast authentication or authorized channels implicitly", id, err)
	}
}

func TestCallbackIgnoresCancellationRetainsOwnership(t *testing.T) {
	var phase, exited atomic.Bool
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	b := testkit.NewFanout()
	o := policies()
	o.Authenticate = func(context.Context, *http.Request) (stream.Identity, error) {
		if phase.Load() {
			close(entered)
			<-release
			exited.Store(true)
		}
		return stream.Identity{Subject: "trusted"}, nil
	}
	e := running(t, b, o)
	c := admit(t, e, "room:1")
	phase.Store(true)
	event := event("room:1")
	result := make(chan error, 1)
	go func() { _, err := c.Check(t.Context(), &event); result <- err }()
	<-entered
	for _, close := range []func(context.Context) error{e.Close, c.Close} {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		err := close(ctx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) || exited.Load() {
			t.Error("uncooperative callback ownership released", err)
		}
	}
	unblock()
	if err := <-result; err == nil {
		t.Fatal("expired callback succeeded")
	}
	if err := e.Close(t.Context()); err != nil || !exited.Load() {
		t.Fatal("repeated close did not join callback", err)
	}
}

func TestCallbackTimeoutBoundsWholePolicyBatch(t *testing.T) {
	var phase atomic.Bool
	b := testkit.NewFanout()
	o := policies()
	o.CallbackTimeout = 50 * time.Millisecond
	o.Authorize = func(ctx context.Context, _ stream.Identity, _ string) error {
		if phase.Load() {
			timer := time.NewTimer(30 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	e := running(t, b, o)
	c := admit(t, e, "room:1", "room:2")
	phase.Store(true)
	makeDue(c)
	if _, err := c.Check(t.Context(), nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("each channel received a fresh full callback budget", err)
	}
}

func TestDynamicPolicyOperationalFailureEndsClient(t *testing.T) {
	for _, mode := range []string{"panic", "deadline", "operation"} {
		t.Run(mode, func(t *testing.T) {
			var phase atomic.Bool
			b := testkit.NewFanout()
			o := policies()
			o.CallbackTimeout = 10 * time.Millisecond
			o.Authorize = func(ctx context.Context, _ stream.Identity, _ string) error {
				if phase.Load() {
					switch mode {
					case "panic":
						panic("private")
					case "deadline":
						<-ctx.Done()
						return ctx.Err()
					default:
						return errors.New("private backend error")
					}
				}
				return nil
			}
			e := running(t, b, o)
			c := admit(t, e, "room:1")
			phase.Store(true)
			if err := c.Change(t.Context(), []string{"room:2"}, nil); !errors.Is(err, broadcast.ErrUnavailable) {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
			defer cancel()
			if _, err := c.Next(ctx); !errors.Is(err, broadcast.ErrUnavailable) {
				t.Fatal("failed command policy left client usable", err)
			}
		})
	}
}

func TestRefreshDoesNotExtendLifetime(t *testing.T) {
	b := testkit.NewFanout()
	e := running(t, b, policies())
	c := admit(t, e, "room:1")
	before, ok := c.life.Deadline()
	if !ok {
		t.Fatal("client lifetime is unbounded")
	}
	event := event("room:1")
	if _, err := c.Check(t.Context(), &event); err != nil {
		t.Fatal(err)
	}
	after, ok := c.life.Deadline()
	if !ok || !before.Equal(after) {
		t.Fatal("refresh extended original client lifetime")
	}
}

func TestIdentityChangeHasDistinctTerminalCategory(t *testing.T) {
	var changed atomic.Bool
	o := policies()
	o.Authenticate = func(context.Context, *http.Request) (stream.Identity, error) {
		subject := "trusted"
		if changed.Load() {
			subject = "other"
		}
		return stream.Identity{Subject: subject}, nil
	}
	e := running(t, testkit.NewFanout(), o)
	c := admit(t, e, "room:1")
	changed.Store(true)
	next := event("room:1")
	if _, err := c.Check(t.Context(), &next); !errors.Is(err, stream.ErrUnauthenticated) {
		t.Fatal(err)
	}
	if got := c.Termination().Category; got != "identity_changed" {
		t.Fatalf("terminal category=%s", got)
	}
}
