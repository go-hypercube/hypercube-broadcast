package broadcast

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// serviceFor constructs the real service with a boundary publisher.
func serviceFor(t *testing.T, p Publisher) *Service {
	t.Helper()
	s, err := NewService(Options{Publisher: p})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestServiceCompletionAndIsolation(t *testing.T) {
	var got Event
	s := serviceFor(t, PublisherFunc(func(_ context.Context, e Event) error { got = e; return nil }))
	e := completed()
	e.ID = ""
	e.Time = time.Time{}
	e.Data = []byte(`{"x":1}`)
	if err := s.Publish(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	if got.ID == "" || got.Time.IsZero() || got.Time.Location() != time.UTC {
		t.Fatal("missing completion")
	}
	e.Data[5] = '2'
	if string(got.Data) != `{"x":1}` || e.ID != "" || !e.Time.IsZero() {
		t.Fatal("caller data or envelope ownership lost")
	}
	e = completed()
	if err := s.Publish(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	if got.ID != e.ID || got.Time != e.Time {
		t.Fatal("completed input changed")
	}
}

func TestServiceDelegatesOnce(t *testing.T) {
	calls := 0
	cause := errors.New("private backend failure")
	s := serviceFor(t, PublisherFunc(func(context.Context, Event) error { calls++; return errors.Join(ErrSubmissionUncertain, cause) }))
	if err := s.Publish(t.Context(), completed()); !errors.Is(err, cause) || !errors.Is(err, ErrSubmissionUncertain) {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("publication attempts: %d", calls)
	}
	raw, err := EncodeEvent(completed(), 4096)
	if err != nil {
		t.Fatal(err)
	}
	s, err = NewService(Options{Publisher: PublisherFunc(func(context.Context, Event) error { calls++; return nil }), MaxEventBytes: len(raw)})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Publish(t.Context(), completed()); err != nil {
		t.Fatal(err)
	}
	s, err = NewService(Options{Publisher: s.publisher, MaxEventBytes: len(raw) - 1})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Publish(t.Context(), completed()); !errors.Is(err, ErrTooLarge) {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatal("invalid event submitted")
	}
}

func TestServiceConcurrentPublication(t *testing.T) {
	var mu sync.Mutex
	ids := map[string]bool{}
	s := serviceFor(t, PublisherFunc(func(_ context.Context, e Event) error {
		mu.Lock()
		defer mu.Unlock()
		if ids[e.ID] {
			t.Error("duplicate random ID")
		}
		ids[e.ID] = true
		return nil
	}))
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			e := completed()
			e.ID = ""
			if err := s.Publish(t.Context(), e); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if len(ids) != 50 {
		t.Fatal("lost publications")
	}
}

func TestServiceCancellationAndDeadline(t *testing.T) {
	calls := 0
	s := serviceFor(t, PublisherFunc(func(context.Context, Event) error { calls++; return nil }))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.Publish(ctx, Event{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Fatal("submitted canceled input")
	}
	deadline := time.Now().Add(time.Second)
	ctx, cancel = context.WithDeadline(t.Context(), deadline)
	defer cancel()
	s = serviceFor(t, PublisherFunc(func(ctx context.Context, _ Event) error {
		got, ok := ctx.Deadline()
		if !ok || !got.Equal(deadline) {
			t.Fatal("caller deadline lost")
		}
		return nil
	}))
	if err := s.Publish(ctx, completed()); err != nil {
		t.Fatal(err)
	}
	s, err := NewService(Options{Publisher: PublisherFunc(func(ctx context.Context, _ Event) error { <-ctx.Done(); return ctx.Err() }), Timeout: time.Nanosecond})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Publish(t.Context(), completed()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func TestServiceObservedSuccessWinsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	s := serviceFor(t, PublisherFunc(func(context.Context, Event) error { cancel(); return nil }))
	if err := s.Publish(ctx, completed()); err != nil {
		t.Fatalf("observed success replaced by cancellation: %v", err)
	}
}

// nilPublisher rejects a constructor that accepts a typed nil collaborator.
type nilPublisher struct{}

func (*nilPublisher) Publish(context.Context, Event) error { panic("typed nil called") }

// TestTypedNilPublisher rejects an absent required collaborator through typed options.
func TestTypedNilPublisher(t *testing.T) {
	if _, err := NewService(Options{Publisher: (*nilPublisher)(nil)}); err == nil {
		t.Fatal("accepted typed nil publisher")
	}
}
