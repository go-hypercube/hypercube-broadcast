package broadcasttest

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// TestConformanceAwaitsAsynchronousIngress reproduces a correct backend whose
// submission completes before its subscription reader processes all frames.
func TestConformanceAwaitsAsynchronousIngress(t *testing.T) {
	if os.Getenv("BROADCAST_CONFORMANCE_FIXTURE") == "async" {
		RunFanout(t, func(t *testing.T) broadcast.Fanout { t.Helper(); return &delayedFanout{} })
		return
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestConformanceAwaitsAsynchronousIngress$/(count_overflow_is_terminal|aggregate_byte_overflow_is_terminal)$")
	cmd.Env = append(os.Environ(), "BROADCAST_CONFORMANCE_FIXTURE=async")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("conformance rejected asynchronously delivered overflow: %v\n%s", err, out)
	}
}

// TestConformanceRejectsIgnoredLifetime verifies the helper rejects a driver
// that ignores Open's lifetime and returns the Receive caller's deadline only.
func TestConformanceRejectsIgnoredLifetime(t *testing.T) {
	if os.Getenv("BROADCAST_CONFORMANCE_FIXTURE") == "lifetime" {
		RunFanout(t, func(t *testing.T) broadcast.Fanout { t.Helper(); return &delayedFanout{ignoreLifetime: true} })
		return
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestConformanceRejectsIgnoredLifetime$/lifetime_cancellation_discards_queue$")
	cmd.Env = append(os.Environ(), "BROADCAST_CONFORMANCE_FIXTURE=lifetime")
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("conformance accepted ignored lifetime: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), context.DeadlineExceeded.Error()) {
		t.Fatalf("fixture failed for another reason: %s", out)
	}
}

// delayedFanout models submission acknowledgments and an independently lagging
// subscription reader. Only the selected conformance cases run in child tests.
// Pending counts model backend/socket frames, rather than retained driver data.
type delayedFanout struct {
	// sub is the one session exercised by a selected fixture case.
	sub *delayedSubscription
	// ignoreLifetime selects a deliberately broken lifetime implementation.
	ignoreLifetime bool
}

// Open installs the scripted session; no workers or external sockets are used.
func (f *delayedFanout) Open(context.Context) (broadcast.Subscription, error) {
	f.sub = &delayedSubscription{ignoreLifetime: f.ignoreLifetime, channels: make(map[string]bool)}
	return f.sub, nil
}

// Publish schedules ingress independently of the subscriber's observed queue.
func (f *delayedFanout) Publish(_ context.Context, e broadcast.Event) error {
	raw, err := broadcast.EncodeEvent(e, 65536)
	if err != nil {
		return err
	}
	f.sub.count++
	f.sub.bytes += len(raw)
	return nil
}

// Close has no external resources in this deliberately small protocol fixture.
func (*delayedFanout) Close(context.Context) error { return nil }

// delayedSubscription exposes one event before an acknowledged change advances
// past all prior backend frames. This is legal for an asynchronous driver.
type delayedSubscription struct {
	// channels distinguishes real backend changes from local idempotent no-ops.
	channels map[string]bool
	// count is the number of scheduled backend frames.
	count int
	// bytes is the complete size of scheduled backend frames.
	bytes int
	// overflow is observed only after an ingress ordering barrier.
	overflow bool
	// ignoreLifetime makes Receive model a driver that misses its lifetime.
	ignoreLifetime bool
}

// Subscribe acknowledges initial changes and then processes preceding ingress
// before acknowledging a new channel. Overflow is a terminal response.
func (s *delayedSubscription) Subscribe(_ context.Context, channels ...string) error {
	changed := false
	for _, channel := range channels {
		if !s.channels[channel] {
			changed = true
			s.channels[channel] = true
		}
	}
	if !changed {
		return nil
	}
	if s.count > 256 || s.bytes > 4194304 {
		s.overflow = true
		return broadcast.ErrSlowConsumer
	}
	return nil
}

// Unsubscribe is unused by the selected fixture cases.
func (*delayedSubscription) Unsubscribe(context.Context, ...string) error { return nil }

// Receive exposes the precise ordering/lifetime counterexamples under review.
func (s *delayedSubscription) Receive(context.Context) (broadcast.Event, error) {
	if s.ignoreLifetime {
		return broadcast.Event{}, context.DeadlineExceeded
	}
	if s.overflow {
		return broadcast.Event{}, broadcast.ErrSlowConsumer
	}
	return conformanceEvent(), nil
}

// Close deliberately returns nil even in the broken-lifetime counterexample.
func (*delayedSubscription) Close(context.Context) error { return nil }
