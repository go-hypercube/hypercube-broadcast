package gateway

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
	"github.com/go-hypercube/hypercube-broadcast/stream"
)

func TestStartOnceAndCloseBeforeStart(t *testing.T) {
	b := testkit.NewFanout()
	e, err := New(b, policies())
	if err != nil {
		t.Fatal(err)
	}
	if err = e.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err = e.Start(t.Context()); !errors.Is(err, broadcast.ErrClosed) {
		t.Fatal("closed engine reopened", err)
	}
	if b.OpenCount.Load() != 0 {
		t.Fatal("close-before-start acquired a backend")
	}
	e = running(t, b, policies())
	if err = e.Start(t.Context()); !errors.Is(err, stream.ErrStarted) {
		t.Fatal("second start accepted", err)
	}
}

func TestCloseInterruptsAndJoins(t *testing.T) {
	closing := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	b := testkit.NewFanout()
	b.BeforeClose = func(context.Context) error { close(closing); <-release; return nil }
	e := running(t, b, policies())
	c := admit(t, e, "room:1")
	interrupted := make(chan struct{})
	c.SetInterrupt(func() { _ = e.Health(); _ = c.Termination(); close(interrupted) })
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- e.Close(ctx) }()
	select {
	case <-interrupted:
	case <-time.After(time.Second):
		t.Fatal("transport hook was not invoked outside locks")
	}
	<-closing
	if err := <-result; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("backend cleanup was not retained", err)
	}
	unblock()
	if err := e.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if c.Termination().Category != "closed" {
		t.Fatal("normal close was mislabeled as reset", c.Termination())
	}
}

func TestRepeatedCloseContinuesJoin(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	b := testkit.NewFanout()
	e := running(t, b, policies())
	c := admit(t, e, "room:1")
	c.SetInterrupt(func() { close(entered); <-release })
	result := make(chan error, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	go func() { result <- e.Close(ctx) }()
	<-entered
	if err := <-result; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("running hook reported joined", err)
	}
	ctx2, done := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer done()
	if err := e.Close(ctx2); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("repeated close abandoned old owner", err)
	}
	unblock()
	if err := e.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestInterruptInstallRace(t *testing.T) {
	b := testkit.NewFanout()
	o := policies()
	o.AllowEmptyChannels = true
	e := running(t, b, o)
	for range 50 {
		c := admit(t, e)
		var calls atomic.Int32
		installed := make(chan struct{})
		closed := make(chan error, 1)
		go func() { c.SetInterrupt(func() { calls.Add(1) }); close(installed) }()
		go func() { closed <- c.Close(t.Context()) }()
		<-installed
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
		c.SetInterrupt(func() { calls.Add(1) })
		if calls.Load() != 1 {
			t.Fatal("raced hook omitted or duplicated", calls.Load())
		}
	}
}

func TestCloseHonorsSmallerBudget(t *testing.T) {
	for _, callerSmaller := range []bool{false, true} {
		t.Run(map[bool]string{false: "configured", true: "caller"}[callerSmaller], func(t *testing.T) {
			entered := make(chan struct{})
			release := make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			b := testkit.NewFanout()
			b.BeforeOpen = func(context.Context) error { close(entered); <-release; return nil }
			o := policies()
			o.ShutdownTimeout = 10 * time.Millisecond
			caller := time.Second
			if callerSmaller {
				o.ShutdownTimeout = time.Second
				caller = 10 * time.Millisecond
			}
			e, err := New(b, o)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = e.Close(t.Context()) }()
			if err = e.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			<-entered
			ctx, cancel := context.WithTimeout(t.Context(), caller)
			defer cancel()
			result := make(chan error, 1)
			go func() { result <- e.Close(ctx) }()
			select {
			case err = <-result:
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal(err)
				}
			case <-time.After(200 * time.Millisecond):
				unblock()
				t.Fatal("larger close budget overrode the smaller bound")
			}
			unblock()
			if err = e.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRetainedCallbackStillCountsAgainstCapacity(t *testing.T) {
	var phase atomic.Bool
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	b := testkit.NewFanout()
	o := policies()
	o.MaxConnections = 1
	o.Authenticate = func(context.Context, *http.Request) (stream.Identity, error) {
		if phase.Load() {
			close(entered)
			<-release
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
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if err := c.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	phase.Store(false)
	if client, err := e.Admit(t.Context(), request(), []string{"room:2"}); !errors.Is(err, stream.ErrCapacity) {
		if client != nil {
			_ = client.Close(t.Context())
		}
		t.Error("unjoined callback bypassed the work bound", err)
	}
	unblock()
	if err := <-result; err == nil {
		t.Fatal("canceled callback succeeded")
	}
	if err := c.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	_ = admit(t, e, "room:2")
}

func TestInterruptPanicAndLateInstallation(t *testing.T) {
	b := testkit.NewFanout()
	e := running(t, b, policies())
	c := admit(t, e, "room:1")
	c.SetInterrupt(func() { panic("private transport diagnostic") })
	if err := c.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	late := admit(t, e, "room:1")
	if err := late.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	late.SetInterrupt(func() { calls.Add(1) })
	if calls.Load() != 1 {
		t.Fatal("late installation was not interrupted synchronously")
	}
	late.SetInterrupt(func() { calls.Add(1) })
	if calls.Load() != 1 {
		t.Fatal("late hook ran twice")
	}
}

func TestCanceledStartDoesNotAcquireBackend(t *testing.T) {
	b := testkit.NewFanout()
	e, err := New(b, policies())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close(t.Context()) }()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err = e.Start(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled Start launched work", err)
	}
	if b.OpenCount.Load() != 0 {
		t.Fatal("canceled Start acquired a backend")
	}
}
