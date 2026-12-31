package broadcasttest

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// RunFanout exercises shared exact-channel, ownership, cancellation, queue and
// lifecycle contracts. Each factory invocation must return a new independent
// fanout using DefaultFanoutOptions limits and an explicit isolated namespace.
// The helper owns/joins returned fanouts and subscriptions. Real-service factories
// must fail (not skip) when their explicit test endpoint is configured.
func RunFanout(t *testing.T, newFanout func(*testing.T) broadcast.Fanout) {
	t.Helper()
	t.Run("trace_carrier_isolation", func(t *testing.T) {
		f := ownedFanout(t, newFanout)
		a := open(t, f, t.Context())
		b := open(t, f, t.Context())
		must(t, a.Subscribe(t.Context(), "room:1"))
		must(t, b.Subscribe(t.Context(), "room:1"))
		e := conformanceEvent()
		e.Carrier = map[string]string{"traceparent": "parent"}
		must(t, f.Publish(t.Context(), e))
		e.Carrier["traceparent"] = "changed"
		first := receive(t, a)
		if first.Carrier["traceparent"] != "parent" {
			t.Fatal("carrier lost or aliased publisher")
		}
		first.Carrier["traceparent"] = "consumer"
		if receive(t, b).Carrier["traceparent"] != "parent" {
			t.Fatal("carrier aliased another subscriber")
		}
	})
	t.Run("pre_submission_cancellation_has_no_effect", func(t *testing.T) {
		f := ownedFanout(t, newFanout)
		s := open(t, f, t.Context())
		must(t, s.Subscribe(t.Context(), "room:1"))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := f.Open(ctx); !errors.Is(err, context.Canceled) {
			t.Fatal("canceled Open admitted", err)
		}
		e := conformanceEvent()
		e.ID = "canceled"
		if err := f.Publish(ctx, e); !errors.Is(err, context.Canceled) || errors.Is(err, broadcast.ErrSubmissionUncertain) {
			t.Fatal("pre-submission cancellation misclassified", err)
		}
		e.ID = "after-cancel"
		must(t, f.Publish(t.Context(), e))
		if receive(t, s).ID != e.ID {
			t.Fatal("canceled publication escaped")
		}
	})
	t.Run("count_capacity_and_release", func(t *testing.T) {
		f := ownedFanout(t, newFanout)
		s := open(t, f, t.Context())
		must(t, s.Subscribe(t.Context(), "room:1"))
		for range 256 {
			must(t, f.Publish(t.Context(), conformanceEvent()))
		}
		// A remote acknowledgment also fences the asynchronous ingress path.
		must(t, s.Subscribe(t.Context(), "broadcasttest:full-barrier"))
		_ = receive(t, s)
		must(t, f.Publish(t.Context(), conformanceEvent()))
		must(t, s.Subscribe(t.Context(), "broadcasttest:refill-barrier"))
		for range 256 {
			_ = receive(t, s)
		}
	})
	t.Run("acknowledged_exact_idempotent_changes", func(t *testing.T) {
		f := ownedFanout(t, newFanout)
		s := open(t, f, t.Context())
		must(t, s.Subscribe(t.Context(), "room:1", "room:1"))
		must(t, s.Subscribe(t.Context()))
		must(t, s.Unsubscribe(t.Context(), "absent"))
		e := conformanceEvent()
		other := e
		other.Channel = "room:10"
		must(t, f.Publish(t.Context(), other))
		must(t, f.Publish(t.Context(), e))
		got := receive(t, s)
		if got.ID != e.ID || got.Channel != "room:1" {
			t.Fatal("exact channel or acknowledgment violated")
		}
		must(t, s.Unsubscribe(t.Context(), "room:1", "room:1"))
		must(t, s.Subscribe(t.Context(), "next"))
		must(t, f.Publish(t.Context(), e))
		e.Channel = "next"
		must(t, f.Publish(t.Context(), e))
		if receive(t, s).Channel != "next" {
			t.Fatal("removed membership retained")
		}
	})
	t.Run("invalid_changes_are_atomic", func(t *testing.T) {
		f := ownedFanout(t, newFanout)
		s := open(t, f, t.Context())
		if err := s.Subscribe(t.Context(), "room:1", "bad*"); !errors.Is(err, broadcast.ErrInvalidEvent) {
			t.Fatal(err)
		}
		must(t, s.Subscribe(t.Context(), "next"))
		e := conformanceEvent()
		must(t, f.Publish(t.Context(), e))
		e.Channel = "next"
		must(t, f.Publish(t.Context(), e))
		if receive(t, s).Channel != "next" {
			t.Fatal("invalid change partially committed")
		}
	})
	t.Run("receive_cancellation_is_local", func(t *testing.T) {
		f := ownedFanout(t, newFanout)
		s := open(t, f, t.Context())
		must(t, s.Subscribe(t.Context(), "room:1"))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := s.Receive(ctx); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		must(t, f.Publish(t.Context(), conformanceEvent()))
		_ = receive(t, s)
	})
	t.Run("lifetime_cancellation_discards_queue", func(t *testing.T) {
		f := ownedFanout(t, newFanout)
		life, cancel := context.WithCancel(t.Context())
		s := open(t, f, life)
		must(t, s.Subscribe(t.Context(), "room:1"))
		must(t, f.Publish(t.Context(), conformanceEvent()))
		cancel()
		ctx, done := context.WithTimeout(t.Context(), time.Second)
		defer done()
		if _, err := s.Receive(ctx); err == nil || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("lifetime cancellation did not terminate session: %v", err)
		}
		if err := s.Subscribe(ctx, "after-lifetime"); err == nil || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("lifetime cancellation left membership changes usable: %v", err)
		}
		must(t, s.Close(ctx))
		must(t, s.Close(ctx))
	})
	t.Run("canceled_change_invalidates", func(t *testing.T) {
		f := ownedFanout(t, newFanout)
		s := open(t, f, t.Context())
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := s.Subscribe(ctx, "room:1"); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		ctx, done := context.WithTimeout(t.Context(), time.Second)
		defer done()
		if _, err := s.Receive(ctx); err == nil || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("session did not terminate: %v", err)
		}
	})
	t.Run("payload_ownership", func(t *testing.T) {
		f := ownedFanout(t, newFanout)
		a := open(t, f, t.Context())
		b := open(t, f, t.Context())
		must(t, a.Subscribe(t.Context(), "room:1"))
		must(t, b.Subscribe(t.Context(), "room:1"))
		e := conformanceEvent()
		e.Data = []byte(`{"x":1}`)
		must(t, f.Publish(t.Context(), e))
		e.Data[5] = '9'
		first := receive(t, a)
		first.Data[5] = '8'
		if string(receive(t, b).Data) != `{"x":1}` {
			t.Fatal("payload aliases publisher or another receiver")
		}
	})
	t.Run("count_overflow_is_terminal", func(t *testing.T) {
		f := ownedFanout(t, newFanout)
		s := open(t, f, t.Context())
		must(t, s.Subscribe(t.Context(), "room:1"))
		for range 257 {
			must(t, f.Publish(t.Context(), conformanceEvent()))
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		// A new-channel acknowledgment follows preceding inbound frames; a
		// local idempotent no-op cannot fence an asynchronous SDK reader.
		if err := s.Subscribe(ctx, "broadcasttest:overflow-barrier"); err != nil && !errors.Is(err, broadcast.ErrSlowConsumer) {
			t.Fatalf("overflow ingress barrier: %v", err)
		}
		if _, err := s.Receive(ctx); !errors.Is(err, broadcast.ErrSlowConsumer) {
			t.Fatalf("want terminal count overflow, got %v", err)
		}
	})
	t.Run("aggregate_byte_overflow_is_terminal", func(t *testing.T) {
		f := ownedFanout(t, newFanout)
		s := open(t, f, t.Context())
		must(t, s.Subscribe(t.Context(), "room:1", "room:2"))
		e := conformanceEvent()
		e.Data = []byte(`"` + strings.Repeat("x", 60000) + `"`)
		for i := range 72 {
			if i%2 == 0 {
				e.Channel = "room:1"
			} else {
				e.Channel = "room:2"
			}
			must(t, f.Publish(t.Context(), e))
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		// A new-channel acknowledgment follows preceding inbound frames; a
		// local idempotent no-op cannot fence an asynchronous SDK reader.
		if err := s.Subscribe(ctx, "broadcasttest:overflow-barrier"); err != nil && !errors.Is(err, broadcast.ErrSlowConsumer) {
			t.Fatalf("overflow ingress barrier: %v", err)
		}
		if _, err := s.Receive(ctx); !errors.Is(err, broadcast.ErrSlowConsumer) {
			t.Fatalf("want aggregate byte overflow, got %v", err)
		}
	})
	t.Run("concurrent_changes_close_and_repeated_join", func(t *testing.T) {
		f := ownedFanout(t, newFanout)
		s := open(t, f, t.Context())
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() { _ = s.Subscribe(t.Context(), "room:1"); _ = s.Unsubscribe(t.Context(), "room:1") })
			wg.Go(func() { _ = s.Close(t.Context()) })
		}
		wg.Wait()
		must(t, f.Close(t.Context()))
		must(t, f.Close(t.Context()))
		if _, err := f.Open(t.Context()); !errors.Is(err, broadcast.ErrClosed) {
			t.Fatal(err)
		}
		if err := f.Publish(t.Context(), conformanceEvent()); !errors.Is(err, broadcast.ErrClosed) {
			t.Fatal(err)
		}
	})
}

// ownedFanout registers a finite independent teardown budget.
func ownedFanout(t *testing.T, factory func(*testing.T) broadcast.Fanout) broadcast.Fanout {
	t.Helper()
	f := factory(t)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		must(t, f.Close(ctx))
	})
	return f
}

// open establishes a lifetime-owned subscription and registers bounded teardown.
func open(t *testing.T, f broadcast.Fanout, life context.Context) broadcast.Subscription {
	t.Helper()
	s, err := f.Open(life)
	must(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		must(t, s.Close(ctx))
	})
	return s
}

// receive enforces a finite budget so a broken driver fails instead of hanging.
func receive(t *testing.T, s broadcast.Subscription) broadcast.Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	e, err := s.Receive(ctx)
	must(t, err)
	return e
}

// must reports an unexpected operation failure.
func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// conformanceEvent is a fixed complete envelope independent of Service.
func conformanceEvent() broadcast.Event {
	return broadcast.Event{ID: "test-1", Channel: "room:1", Name: "changed", Time: time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC), Data: []byte(`null`)}
}
