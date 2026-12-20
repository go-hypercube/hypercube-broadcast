package gateway

import (
	"context"
	"errors"
	"io"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
	"github.com/go-hypercube/hypercube-broadcast/stream"
)

func scheduled(t *testing.T, clock *testkit.Clock) time.Duration {
	t.Helper()
	select {
	case delay := <-clock.Scheduled:
		return delay
	case <-time.After(time.Second):
		t.Fatal("supervisor did not schedule retry")
		return 0
	}
}

func recoveryOptions(clock *testkit.Clock) Options {
	o := policies()
	o.clock = clock
	o.random = func(int64) int64 { return 0 }
	return o
}

func TestStartNonblockingUnavailableBackend(t *testing.T) {
	b := testkit.NewFanout()
	b.BeforeOpen = func(context.Context) error { return broadcast.ErrUnavailable }
	clock := testkit.NewClock()
	o := recoveryOptions(clock)
	e, err := New(b, o)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close(t.Context()) }()
	if err = e.Start(t.Context()); err != nil {
		t.Fatal("Start waited for availability", err)
	}
	delay := scheduled(t, clock)
	health := e.Health()
	if delay != DefaultOptions().ReconnectMinDelay/2 || health.State != stream.HealthReconnecting || health.Attempt != 1 || !health.NextRetry.Equal(clock.Now().Add(delay)) || health.NextRetry.Location() != time.UTC {
		t.Fatal("incorrect scheduled health", delay, health)
	}
	if err = e.Close(t.Context()); err != nil || clock.Pending() != 0 {
		t.Fatal("retry timer was not canceled/joined", err, clock.Pending())
	}
}

func TestBackoffEqualJitterAndCap(t *testing.T) {
	for _, attempt := range []int{1, 2, 3, 40, math.MaxInt} {
		cap := time.Second
		for i := 1; i < attempt && cap < 8*time.Second; i++ {
			cap = min(8*time.Second, cap*2)
		}
		for _, upper := range []bool{false, true} {
			random := func(n int64) int64 {
				if upper {
					return n - 1
				}
				return 0
			}
			got := backoff(attempt, time.Second, 8*time.Second, random)
			want := cap / 2
			if upper {
				want = cap
			}
			if got != want {
				t.Fatal("equal jitter/cap", attempt, upper, got, want)
			}
		}
	}
	if got := backoff(math.MaxInt, time.Nanosecond, time.Duration(math.MaxInt64), func(n int64) int64 { return n - 1 }); got != time.Duration(math.MaxInt64-1) {
		t.Fatal("backoff overflow", got)
	}
}

func TestRecoveryClearsQueues(t *testing.T) {
	b := testkit.NewFanout()
	clock := testkit.NewClock()
	e := running(t, b, recoveryOptions(clock))
	c := admit(t, e, "room:1")
	marker := admit(t, e, "room:2")
	if err := b.Publish(t.Context(), event("room:1")); err != nil {
		t.Fatal(err)
	}
	if err := b.Publish(t.Context(), event("room:2")); err != nil {
		t.Fatal(err)
	}
	_ = next(t, marker)
	b.Latest().Fail(io.ErrUnexpectedEOF)
	_ = scheduled(t, clock)
	if _, err := c.Next(t.Context()); !errors.Is(err, broadcast.ErrUnavailable) {
		t.Fatal("stale queued broadcast survived failure", err)
	}
	if term := c.Termination(); term.Reason != "reset" {
		t.Fatal("missing reserved terminal control", term)
	}
	if _, err := e.Admit(t.Context(), request(), []string{"room:1"}); !errors.Is(err, broadcast.ErrUnavailable) {
		t.Fatal("admitted during retry", err)
	}
}

func TestRecoveryClosesAffectedClients(t *testing.T) {
	b := testkit.NewFanout()
	clock := testkit.NewClock()
	e := running(t, b, recoveryOptions(clock))
	clients := []*Client{admit(t, e, "room:1"), admit(t, e, "room:2")}
	interrupted := make(chan struct{}, 2)
	for _, c := range clients {
		c.SetInterrupt(func() { interrupted <- struct{}{} })
	}
	b.Latest().Fail(io.ErrUnexpectedEOF)
	_ = scheduled(t, clock)
	for range 2 {
		select {
		case <-interrupted:
		case <-time.After(time.Second):
			t.Fatal("affected transport not interrupted")
		}
	}
	for _, c := range clients {
		if err := c.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRecoveryReconcilesConcurrentRemoval(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	var first atomic.Bool
	first.Store(true)
	b := testkit.NewFanout()
	b.BeforeClose = func(ctx context.Context) error {
		if first.CompareAndSwap(true, false) {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	clock := testkit.NewClock()
	connected := make(chan struct{}, 2)
	o := recoveryOptions(clock)
	o.OnHealth = func(_ context.Context, h stream.Health) {
		if h.State == stream.HealthConnected {
			connected <- struct{}{}
		}
	}
	e := running(t, b, o)
	<-connected
	c := admit(t, e, "room:1")
	b.Latest().Fail(io.ErrUnexpectedEOF)
	<-entered
	if b.OpenCount.Load() != 1 {
		t.Fatal("replacement opened before old resources joined")
	}
	if err := c.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	unblock()
	delay := scheduled(t, clock)
	clock.Advance(delay)
	select {
	case <-connected:
	case <-time.After(time.Second):
		t.Fatal("restoration did not complete")
	}
	if len(b.History()) != 1 {
		t.Fatal("restored abandoned client permissions/topics", b.History())
	}
	if b.OpenCount.Load() != 2 {
		t.Fatal("empty restoration did not establish a real session")
	}
}

func TestSuccessfulRestorationResetsBackoff(t *testing.T) {
	b := testkit.NewFanout()
	var remaining atomic.Int32
	remaining.Store(2)
	b.BeforeOpen = func(context.Context) error {
		if remaining.Add(-1) >= 0 {
			return broadcast.ErrUnavailable
		}
		return nil
	}
	clock := testkit.NewClock()
	connected := make(chan struct{}, 2)
	o := recoveryOptions(clock)
	o.OnHealth = func(_ context.Context, h stream.Health) {
		if h.State == stream.HealthConnected {
			connected <- struct{}{}
		}
	}
	e, err := New(b, o)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close(t.Context()) }()
	if err = e.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	first := scheduled(t, clock)
	clock.Advance(first)
	second := scheduled(t, clock)
	if second != 2*first || e.Health().Attempt != 2 {
		t.Fatal("failure did not increase backoff", second, e.Health())
	}
	clock.Advance(second)
	select {
	case <-connected:
	case <-time.After(time.Second):
		t.Fatal("successful restoration not connected")
	}
	if h := e.Health(); h.Attempt != 0 || !h.NextRetry.IsZero() {
		t.Fatal("connected retained retry metadata", h)
	}
	b.Latest().Fail(io.ErrUnexpectedEOF)
	if retry := scheduled(t, clock); retry != first || e.Health().Attempt != 1 {
		t.Fatal("successful restoration did not reset backoff", retry, e.Health())
	}
}

func TestRecoveryRejectsMalformedBackendEvent(t *testing.T) {
	for _, oversize := range []bool{false, true} {
		t.Run(map[bool]string{false: "invalid", true: "oversize"}[oversize], func(t *testing.T) {
			b := testkit.NewFanout()
			clock := testkit.NewClock()
			o := recoveryOptions(clock)
			o.MaxEventBytes = 512
			e := running(t, b, o)
			c := admit(t, e, "room:1")
			malformed := event("room:1")
			want := broadcast.ErrInvalidEvent
			if oversize {
				malformed.Data = []byte(`"` + strings.Repeat("x", 600) + `"`)
				want = broadcast.ErrTooLarge
			} else {
				malformed.Data = []byte("invalid JSON")
			}
			if err := b.Latest().Emit(t.Context(), malformed); err != nil {
				t.Fatal(err)
			}
			_ = scheduled(t, clock)
			if _, err := c.Next(t.Context()); !errors.Is(err, broadcast.ErrUnavailable) || !errors.Is(err, want) {
				t.Fatal("malformed ingress was silently discarded or misclassified", err)
			}
		})
	}
}
