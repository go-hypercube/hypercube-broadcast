// Package broadcasttest supplies standalone recording and reusable driver
// conformance tests. Recorder deliberately retains history for tests; it is not
// a production inbox, durable history, or bounded fanout implementation.
package broadcasttest

import (
	"context"
	"sync"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// Recorder is a concurrency-safe, zero-value-ready completed-event publisher.
// It owns deep copies of retained events until Reset. Its history is unbounded
// and intended for finite tests and demonstrations only.
type Recorder struct {
	// mu protects the event history.
	mu sync.Mutex
	// events owns each retained event and its Data.
	events []broadcast.Event
}

// NewRecorder returns an empty recorder without workers or external resources.
func NewRecorder() *Recorder { return &Recorder{} }

// Publish records an independently owned, already completed event. Unlike
// Service, it never fills ID/time; canceled or invalid input is not recorded.
func (r *Recorder) Publish(ctx context.Context, e broadcast.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := e.Validate(); err != nil {
		return err
	}
	e = e.Clone()
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	r.events = append(r.events, e)
	return nil
}

// Events returns a fully independent snapshot, safe to mutate after return.
func (r *Recorder) Events() []broadcast.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make([]broadcast.Event, len(r.events))
	for i, e := range r.events {
		result[i] = e.Clone()
	}
	return result
}

// Reset releases all retained event references without mutating old snapshots.
func (r *Recorder) Reset() { r.mu.Lock(); defer r.mu.Unlock(); r.events = nil }
