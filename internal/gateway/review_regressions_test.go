package gateway

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/httpgate"
	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
	"github.com/go-hypercube/hypercube-broadcast/stream"
)

func TestOperationalPolicyFailureRetainsDenialCause(t *testing.T) {
	for _, mode := range []string{"timeout", "panic", "joined_deadline"} {
		t.Run(mode, func(t *testing.T) {
			var phase atomic.Bool
			b := testkit.NewFanout()
			o := policies()
			o.CallbackTimeout = 10 * time.Millisecond
			o.Authorize = func(ctx context.Context, _ stream.Identity, _ string) error {
				if phase.Load() {
					switch mode {
					case "panic":
						panic(stream.ErrForbidden)
					case "timeout":
						<-ctx.Done()
						return stream.ErrForbidden
					default:
						return errors.Join(stream.ErrForbidden, context.DeadlineExceeded)
					}
				}
				return nil
			}
			e := running(t, b, o)
			c := admit(t, e, "room:1")
			phase.Store(true)
			err := c.Change(t.Context(), []string{"room:2"}, nil)
			if !errors.Is(err, broadcast.ErrUnavailable) || !errors.Is(err, stream.ErrForbidden) {
				t.Error("operational classification or retained cause lost", err)
			}
			if httpgate.Status(err) != http.StatusServiceUnavailable {
				t.Error("operational failure was presented as denial", httpgate.Status(err))
			}
			if c.Termination().Category != "unavailable" {
				t.Error("operational failure did not take terminal priority", c.Termination())
			}
			if err = b.Publish(t.Context(), event("room:1")); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			if _, err = c.Next(ctx); !errors.Is(err, broadcast.ErrUnavailable) {
				t.Fatal("operational policy failure left old membership usable", err)
			}
		})
	}
}

func TestOperationalHTTPClassificationPrecedesRetainedCauses(t *testing.T) {
	_, requestErr := httpgate.Channels(httptest.NewRequest(http.MethodGet, "http://example.test/events", nil), httpgate.Limits{MaxURLBytes: 1024, MaxChannels: 1})
	for _, cause := range []error{stream.ErrForbidden, stream.ErrUnauthenticated, requestErr} {
		err := policyError(callback(t.Context(), func() error { panic(cause) }))
		if !errors.Is(err, broadcast.ErrUnavailable) || !errors.Is(err, cause) {
			t.Error("callback cause was not preserved", err)
		}
		if got := httpgate.Status(err); got != http.StatusServiceUnavailable {
			t.Errorf("operational callback failure mapped to %d", got)
		}
	}
	if httpgate.Status(stream.ErrForbidden) != 403 || httpgate.Status(stream.ErrUnauthenticated) != 401 || httpgate.Status(requestErr) != 400 {
		t.Fatal("definitive request/denial categories changed")
	}
}

// phaseContext observes parent-context use only after the addition policy has
// completed. At that point cancellation cannot be mistaken for callback failure.
type phaseContext struct {
	context.Context
	armed   *atomic.Bool
	entered chan struct{}
	once    sync.Once
}

func (c *phaseContext) Done() <-chan struct{} {
	if c.armed.Load() {
		c.once.Do(func() { close(c.entered) })
	}
	return c.Context.Done()
}

func TestQueuedRegistryChangeHonorsClientLifetimeAndBudget(t *testing.T) {
	for _, cancelClient := range []bool{false, true} {
		t.Run(map[bool]string{false: "operation_budget", true: "client_lifetime"}[cancelClient], func(t *testing.T) {
			entered := make(chan struct{})
			release := make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			b := testkit.NewFanout()
			b.BeforeChange = func(ctx context.Context, call testkit.Change) error {
				if call.Kind == "subscribe" && len(call.Channels) == 1 && call.Channels[0] == "room:3" {
					close(entered)
					<-release
					return ctx.Err()
				}
				return nil
			}
			var armed atomic.Bool
			o := policies()
			o.OperationTimeout = 20 * time.Millisecond
			if cancelClient {
				o.OperationTimeout = time.Second
			}
			o.Authorize = func(_ context.Context, _ stream.Identity, ch string) error {
				if ch == "room:4" {
					armed.Store(true)
				}
				return nil
			}
			e := running(t, b, o)
			a := admit(t, e, "room:1")
			life, cancel := context.WithCancel(t.Context())
			defer cancel()
			c, err := e.Admit(t.Context(), request().WithContext(life), []string{"room:2"})
			if err != nil {
				t.Fatal(err)
			}
			actor := make(chan error, 1)
			go func() { actor <- a.Change(t.Context(), []string{"room:3"}, nil) }()
			<-entered
			parent := &phaseContext{Context: t.Context(), armed: &armed, entered: make(chan struct{})}
			waiter := make(chan error, 1)
			go func() { waiter <- c.Change(parent, []string{"room:4"}, nil) }()
			<-parent.entered
			if cancelClient {
				cancel()
			}
			select {
			case err = <-waiter:
				if err == nil {
					t.Error("queued canceled change succeeded")
				}
			case <-time.After(150 * time.Millisecond):
				t.Error("queued registry wait ignored its client lifetime or operation budget")
			}
			unblock()
			select {
			case actorErr := <-actor:
				// Its acknowledgment can win its own timer race after release;
				// this test bounds the queued caller, not that separate outcome.
				if actorErr != nil && !errors.Is(actorErr, context.Canceled) && !errors.Is(actorErr, context.DeadlineExceeded) && !errors.Is(actorErr, broadcast.ErrUnavailable) {
					t.Error("unexpected actor failure", actorErr)
				}
			case <-time.After(time.Second):
				t.Fatal("owned actor did not finish after release")
			}
			ctx, done := context.WithTimeout(t.Context(), time.Second)
			defer done()
			if err = c.Close(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestLastReferenceRemovalIndependentOfTransportAndPolicy(t *testing.T) {
	for _, policy := range []bool{false, true} {
		t.Run(map[bool]string{false: "transport_hook", true: "policy_callback"}[policy], func(t *testing.T) {
			entered := make(chan struct{})
			release := make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			b := testkit.NewFanout()
			o := policies()
			o.MaxConnections = 2
			o.MaxActiveChannels = 1
			var phase atomic.Bool
			if policy {
				o.Authenticate = func(context.Context, *http.Request) (stream.Identity, error) {
					if phase.Load() {
						close(entered)
						<-release
					}
					return stream.Identity{Subject: "trusted"}, nil
				}
			}
			e := running(t, b, o)
			c := admit(t, e, "room:1")
			<-b.Changes
			b.Manual.Store(true)
			var checked chan error
			if policy {
				phase.Store(true)
				checked = make(chan error, 1)
				ev := event("room:1")
				go func() { _, err := c.Check(t.Context(), &ev); checked <- err }()
				<-entered
				phase.Store(false)
			} else {
				c.SetInterrupt(func() { close(entered); <-release })
			}
			closed := make(chan error, 1)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			go func() { closed <- c.Close(ctx) }()
			if !policy {
				<-entered
			}
			select {
			case call := <-b.Changes:
				if call.Kind != "unsubscribe" {
					t.Fatal("unexpected remote mutation", call.Kind)
				}
				if err := e.Probe(t.Context(), request(), []string{"room:2"}); !errors.Is(err, stream.ErrCapacity) {
					t.Error("unacknowledged removal freed physical capacity", err)
				}
				call.Reply <- nil
				// This serial registry barrier follows the actual remote ACK, while
				// the transport/policy owner is deliberately still blocked.
				if err := e.request(t.Context(), command{reconcile: true}); err != nil {
					t.Fatal(err)
				}
				if err := e.Probe(t.Context(), request(), []string{"room:2"}); err != nil {
					t.Error("detached topic pinned capacity after its ACK", err)
				}
			case <-time.After(100 * time.Millisecond):
				t.Error("last unsubscribe waited for unrelated client cleanup")
			}
			unblock()
			if checked != nil {
				if checkErr := <-checked; checkErr == nil {
					t.Error("canceled policy callback succeeded")
				}
			}
			if err := <-closed; err != nil {
				t.Fatal(err)
			}
		})
	}
}
