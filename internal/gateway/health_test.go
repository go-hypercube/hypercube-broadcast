package gateway

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
	"github.com/go-hypercube/hypercube-broadcast/stream"
)

func TestHealthNotificationOrder(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	seen := make(chan stream.Health, 8)
	o := policies()
	o.OnHealth = func(_ context.Context, h stream.Health) {
		seen <- h
		if h.State == stream.HealthStarting {
			close(entered)
			<-release
		}
	}
	e, err := New(testkit.NewFanout(), o)
	if err != nil {
		t.Fatal(err)
	}
	// Isolate the health worker: its producer can update multiple states while
	// the observer is held, without acquiring any backend or transport resource.
	e.background.Add(1)
	go e.healthWorker()
	e.mu.Lock()
	e.healthLocked(stream.Health{State: stream.HealthStarting})
	e.mu.Unlock()
	<-entered
	e.mu.Lock()
	e.healthLocked(stream.Health{State: stream.HealthReconnecting, Attempt: 1})
	e.healthLocked(stream.Health{State: stream.HealthConnected})
	e.mu.Unlock()
	read := make(chan stream.Health, 1)
	go func() { read <- e.Health() }()
	select {
	case h := <-read:
		if h.State != stream.HealthConnected {
			t.Fatal("health update waited for observer", h)
		}
	case <-time.After(time.Second):
		t.Fatal("slow observer locked Health")
	}
	if h := <-seen; h.State != stream.HealthStarting {
		t.Fatal(h)
	}
	// Release without closing yet so a connected notification must be observed.
	release <- struct{}{}
	select {
	case h := <-seen:
		if h.State != stream.HealthConnected {
			t.Fatal("pending state was not coalesced in order", h)
		}
	case <-time.After(time.Second):
		t.Fatal("observer did not resume")
	}
	if err = e.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if h := <-seen; h.State != stream.HealthClosed {
		t.Fatal("final health missing", h)
	}
}

func TestCloseRetainsUncooperativeHealthObserver(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	o := policies()
	o.OnHealth = func(_ context.Context, h stream.Health) {
		if h.State == stream.HealthStarting {
			close(entered)
			<-release
		}
	}
	e, err := New(testkit.NewFanout(), o)
	if err != nil {
		t.Fatal(err)
	}
	e.background.Add(1)
	go e.healthWorker()
	e.mu.Lock()
	e.healthLocked(stream.Health{State: stream.HealthStarting})
	e.mu.Unlock()
	<-entered
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if err = e.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("health callback ownership released", err)
	}
	if e.Health().State != stream.HealthClosed {
		t.Fatal("blocked observer delayed health state")
	}
	unblock()
	if err = e.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}
