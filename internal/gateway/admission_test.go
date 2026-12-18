package gateway

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
	"github.com/go-hypercube/hypercube-broadcast/stream"
)

func request() *http.Request {
	return httptest.NewRequest(http.MethodGet, "http://example.test/events?subject=forged", nil)
}

func event(channel string) broadcast.Event {
	return broadcast.Event{ID: "event-1", Channel: channel, Name: "changed", Time: time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC), Data: []byte(`{"x":1}`)}
}

func policies() Options {
	return Options{Authenticate: func(context.Context, *http.Request) (stream.Identity, error) {
		return stream.Identity{Subject: "trusted"}, nil
	}, Authorize: func(context.Context, stream.Identity, string) error { return nil }}
}

func running(t *testing.T, b *testkit.Fanout, o Options) *Engine {
	t.Helper()
	ready := make(chan struct{}, 1)
	original := o.OnHealth
	o.OnHealth = func(ctx context.Context, h stream.Health) {
		if original != nil {
			original(ctx, h)
		}
		if h.State == stream.HealthConnected {
			select {
			case ready <- struct{}{}:
			default:
			}
		}
	}
	e, err := New(b, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := e.Close(ctx); err != nil {
			t.Error(err)
		}
		if b.Closed.Load() != 0 {
			t.Error("engine closed its borrowed fanout")
		}
	})
	if err = e.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ready:
	case <-time.After(time.Second):
		t.Fatal("engine did not establish a real empty session")
	}
	return e
}

func admit(t *testing.T, e *Engine, channels ...string) *Client {
	t.Helper()
	c, err := e.Admit(t.Context(), request(), channels)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := c.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return c
}

func next(t *testing.T, c *Client) broadcast.Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	e, err := c.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestAdmissionAllOrNothing(t *testing.T) {
	b := testkit.NewFanout()
	o := policies()
	o.Authorize = func(_ context.Context, _ stream.Identity, ch string) error {
		if ch == "denied" {
			return stream.ErrForbidden
		}
		return nil
	}
	e := running(t, b, o)
	if c, err := e.Admit(t.Context(), request(), []string{"room:1", "denied"}); c != nil || !errors.Is(err, stream.ErrForbidden) {
		t.Fatal("mixed admission accepted", err)
	}
	if len(b.History()) != 0 {
		t.Fatal("subscribed before complete authorization")
	}
	_ = admit(t, e, "room:1")
}

func TestTrustedSubjectCannotBeForged(t *testing.T) {
	b := testkit.NewFanout()
	o := policies()
	seen := make(chan string, 1)
	o.Authorize = func(_ context.Context, id stream.Identity, _ string) error { seen <- id.Subject; return nil }
	e := running(t, b, o)
	_ = admit(t, e, "room:1")
	if subject := <-seen; subject != "trusted" {
		t.Fatal("client input replaced trusted identity", subject)
	}
}

func TestRegistryFirstLastReference(t *testing.T) {
	b := testkit.NewFanout()
	e := running(t, b, policies())
	a := admit(t, e, "room:1")
	c := admit(t, e, "room:1")
	if len(b.History()) != 1 {
		t.Fatal("shared reference subscribed twice")
	}
	if err := a.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(b.History()) != 1 {
		t.Fatal("non-last close unsubscribed")
	}
	if err := c.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	history := b.History()
	if len(history) != 2 || history[1].Kind != "unsubscribe" {
		t.Fatal("last reference was not joined", history)
	}
}

func TestAdmissionWaitsForAcknowledgment(t *testing.T) {
	b := testkit.NewFanout()
	b.Manual.Store(true)
	e := running(t, b, policies())
	result := make(chan error, 1)
	var c *Client
	go func() { var err error; c, err = e.Admit(t.Context(), request(), []string{"room:1"}); result <- err }()
	call := <-b.Changes
	select {
	case err := <-result:
		t.Fatal("admitted before backend acknowledgment", err)
	default:
	}
	call.Reply <- nil
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	b.Manual.Store(false)
	if err := c.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestAdmissionGenerationRace(t *testing.T) {
	b := testkit.NewFanout()
	b.Manual.Store(true)
	e := running(t, b, policies())
	result := make(chan error, 1)
	go func() { _, err := e.Admit(t.Context(), request(), []string{"room:1"}); result <- err }()
	<-b.Changes
	b.Latest().Fail(io.ErrUnexpectedEOF)
	select {
	case err := <-result:
		if !errors.Is(err, broadcast.ErrUnavailable) {
			t.Fatal("obsolete generation admitted", err)
		}
	case <-time.After(time.Second):
		t.Fatal("generation change did not cancel pending mutation")
	}
}

func TestHeadDoesNotSubscribe(t *testing.T) {
	b := testkit.NewFanout()
	o := policies()
	o.MaxConnections = 1
	e := running(t, b, o)
	r := httptest.NewRequest(http.MethodHead, "http://example.test/events?channel=room:1", nil)
	for range 2 {
		if err := e.Probe(t.Context(), r, []string{"room:1"}); err != nil {
			t.Fatal(err)
		}
	}
	if len(b.History()) != 0 {
		t.Fatal("HEAD subscribed")
	}
	_ = admit(t, e, "room:1")
}

func TestCapacityIncludesPendingAdmissions(t *testing.T) {
	for _, identityLimit := range []bool{false, true} {
		t.Run(map[bool]string{false: "global", true: "per_identity"}[identityLimit], func(t *testing.T) {
			entered := make(chan struct{})
			release := make(chan struct{})
			var calls atomic.Int32
			b := testkit.NewFanout()
			o := policies()
			o.MaxConnections = 1
			block := func() {
				if calls.Add(1) == 1 {
					close(entered)
					<-release
				}
			}
			if identityLimit {
				o.MaxConnections = 2
				o.MaxConnectionsPerIdentity = 1
				o.Authorize = func(context.Context, stream.Identity, string) error { block(); return nil }
			} else {
				o.Authenticate = func(context.Context, *http.Request) (stream.Identity, error) {
					block()
					return stream.Identity{Subject: "trusted"}, nil
				}
			}
			e := running(t, b, o)
			result := make(chan error, 1)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			go func() { _, err := e.Admit(ctx, request(), []string{"room:1"}); result <- err }()
			<-entered
			_, err := e.Admit(t.Context(), request(), []string{"room:2"})
			cancel()
			close(release)
			if !errors.Is(err, stream.ErrCapacity) {
				t.Fatal("pending work escaped capacity", err)
			}
			if err = <-result; err == nil {
				t.Fatal("canceled pending admission committed")
			}
		})
	}
}

func TestAtomicDynamicChange(t *testing.T) {
	b := testkit.NewFanout()
	o := policies()
	var deny atomic.Bool
	o.Authorize = func(_ context.Context, _ stream.Identity, ch string) error {
		if deny.Load() && ch == "room:2" {
			return stream.ErrForbidden
		}
		return nil
	}
	e := running(t, b, o)
	a := admit(t, e, "room:1")
	_ = admit(t, e, "room:2")
	deny.Store(true)
	if err := a.Change(t.Context(), []string{"room:2"}, []string{"room:1"}); !errors.Is(err, stream.ErrForbidden) {
		t.Fatal("shared remote topic bypassed fresh authorization", err)
	}
	if err := a.Change(t.Context(), []string{"room:3"}, []string{"room:3"}); !errors.Is(err, broadcast.ErrInvalidEvent) {
		t.Fatal("overlap accepted", err)
	}
	if len(b.History()) != 2 {
		t.Fatal("denied/invalid change mutated remote membership")
	}
	if err := b.Publish(t.Context(), event("room:1")); err != nil {
		t.Fatal(err)
	}
	if next(t, a).Channel != "room:1" {
		t.Fatal("old membership lost on denial")
	}
}

func TestRemovedChannelQueueDiscard(t *testing.T) {
	b := testkit.NewFanout()
	e := running(t, b, policies())
	c := admit(t, e, "room:1", "room:2")
	for _, ch := range []string{"room:1", "room:2"} {
		if err := b.Publish(t.Context(), event(ch)); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Change(t.Context(), nil, []string{"room:1"}); err != nil {
		t.Fatal(err)
	}
	if next(t, c).Channel != "room:2" {
		t.Fatal("removed-channel event remained queued")
	}
}

func TestFailedChangeInvalidatesAllClients(t *testing.T) {
	b := testkit.NewFanout()
	e := running(t, b, policies())
	a := admit(t, e, "room:1")
	c := admit(t, e, "room:1")
	// Consume the initial change observation before controlling the next one.
	<-b.Changes
	b.Manual.Store(true)
	result := make(chan error, 1)
	go func() { result <- a.Change(t.Context(), []string{"room:2"}, nil) }()
	call := <-b.Changes
	call.Reply <- io.ErrUnexpectedEOF
	if err := <-result; !errors.Is(err, broadcast.ErrUnavailable) {
		t.Fatal(err)
	}
	for _, client := range []*Client{a, c} {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		_, err := client.Next(ctx)
		cancel()
		if !errors.Is(err, broadcast.ErrUnavailable) {
			t.Fatal("failed shared session left a client active", err)
		}
	}
}

func TestChannelCapacityIncludesPendingAcknowledgment(t *testing.T) {
	b := testkit.NewFanout()
	b.Manual.Store(true)
	o := policies()
	o.MaxActiveChannels = 1
	e := running(t, b, o)
	result := make(chan error, 1)
	var c *Client
	go func() { var err error; c, err = e.Admit(t.Context(), request(), []string{"room:1"}); result <- err }()
	call := <-b.Changes
	err := e.Probe(t.Context(), request(), []string{"room:2"})
	call.Reply <- nil
	if admissionErr := <-result; admissionErr != nil {
		t.Fatal(admissionErr)
	}
	b.Manual.Store(false)
	if !errors.Is(err, stream.ErrCapacity) {
		t.Fatal("provisional topic escaped active-channel capacity", err)
	}
	if err = c.Change(t.Context(), []string{"room:2"}, nil); !errors.Is(err, stream.ErrCapacity) {
		t.Fatal("capacity reservation was not atomic", err)
	}
	if len(b.History()) != 1 {
		t.Fatal("denied capacity changed physical membership")
	}
	if err = c.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	_ = admit(t, e, "room:2")
}

func TestAdmissionBudgetDoesNotOwnClientLifetime(t *testing.T) {
	b := testkit.NewFanout()
	e := running(t, b, policies())
	ctx, cancel := context.WithCancel(t.Context())
	c, err := e.Admit(ctx, request(), []string{"room:1"})
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close(t.Context()) }()
	if err = b.Publish(t.Context(), event("room:1")); err != nil {
		t.Fatal(err)
	}
	if next(t, c).Channel != "room:1" {
		t.Fatal("temporary admission budget became connection lifetime")
	}
}

func TestCallbacksOutsideRegistryLocks(t *testing.T) {
	b := testkit.NewFanout()
	o := policies()
	var e *Engine
	o.Authorize = func(context.Context, stream.Identity, string) error {
		if e.Health().State != stream.HealthConnected {
			return broadcast.ErrUnavailable
		}
		return nil
	}
	e = running(t, b, o)
	_ = admit(t, e, "room:1")
}

func TestClientQueueOverflowAndIsolation(t *testing.T) {
	for _, bytes := range []bool{false, true} {
		t.Run(map[bool]string{false: "count", true: "bytes"}[bytes], func(t *testing.T) {
			b := testkit.NewFanout()
			o := policies()
			o.MaxEventBytes = 1024
			o.ClientBufferEvents = 1
			o.ClientBufferBytes = 2048
			if bytes {
				raw, _ := broadcast.EncodeEvent(event("room:1"), 1024)
				o.MaxEventBytes = len(raw)
				o.ClientBufferEvents = 8
				o.ClientBufferBytes = len(raw)
			}
			e := running(t, b, o)
			slow := admit(t, e, "room:1")
			healthy := admit(t, e, "room:2")
			for _, ch := range []string{"room:1", "room:1", "room:2"} {
				if err := b.Publish(t.Context(), event(ch)); err != nil {
					t.Fatal(err)
				}
			}
			_ = next(t, healthy) // one receiver processed both earlier slow-client events.
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if _, err := slow.Next(ctx); !errors.Is(err, broadcast.ErrSlowConsumer) {
				t.Fatal("full queue concealed terminal overflow", err)
			}
			if err := b.Publish(t.Context(), event("room:2")); err != nil {
				t.Fatal(err)
			}
			_ = next(t, healthy)
		})
	}
}

func TestDeferredRemovalTimeoutInvalidatesSharedSession(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	b := testkit.NewFanout()
	b.BeforeChange = func(ctx context.Context, call testkit.Change) error {
		if call.Kind == "subscribe" && len(call.Channels) == 1 && call.Channels[0] == "room:3" {
			close(entered)
			<-release
			return ctx.Err()
		}
		return nil
	}
	o := policies()
	o.OperationTimeout = 20 * time.Millisecond
	e := running(t, b, o)
	a := admit(t, e, "room:1")
	c := admit(t, e, "room:2")
	result := make(chan error, 1)
	go func() { result <- c.Change(t.Context(), []string{"room:3"}, nil) }()
	<-entered
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := a.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if e.Health().State != stream.HealthReconnecting {
		t.Error("failed deferred unsubscribe left the shared session usable")
	}
	// The uncooperative backend is still an owned actor operation. Cleanup must
	// remain incomplete until that callback returns even after session invalidation.
	short, done := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer done()
	if err := e.Close(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Error("blocked actor was reported joined", err)
	}
}
