package broadcast

import (
	"context"
	"crypto/rand"
	"errors"
	"time"
)

// errPublisher is a fixed printable category for arbitrary collaborator errors.
var errPublisher = errors.New("broadcast: publisher failed")

// Service validates/completes envelopes and invokes a borrowed publisher once.
// It is safe for concurrent use when the publisher is safe. It spawns no worker;
// an injected publisher that ignores context retains the call until it returns.
type Service struct {
	// publisher is borrowed for the service lifetime and never closed here.
	publisher Publisher
	// timeout is the per-call maximum duration.
	timeout time.Duration
	// maxEventBytes is the complete canonical envelope limit.
	maxEventBytes int
}

// NewService validates and snapshots options without I/O or owned goroutines.
func NewService(o Options) (*Service, error) {
	if nilValue(o.Publisher) || o.Timeout < 0 || o.MaxEventBytes < 0 {
		return nil, ErrInvalidOptions
	}
	d := DefaultOptions()
	if o.Timeout == 0 {
		o.Timeout = d.Timeout
	}
	if o.MaxEventBytes == 0 {
		o.MaxEventBytes = d.MaxEventBytes
	}
	return &Service{publisher: o.Publisher, timeout: o.Timeout, maxEventBytes: o.MaxEventBytes}, nil
}

// Publish checks initial cancellation, copies Data, completes missing ID/time,
// validates the full encoded size, then submits exactly once. Observed success
// takes precedence over a racing cancellation. Callers may reuse Data on return.
func (s *Service) Publish(ctx context.Context, e Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	e = e.Clone()
	if e.ID == "" {
		e.ID = rand.Text()
	}
	if e.Time.IsZero() {
		e.Time = time.Now().UTC()
	}
	if _, err := EncodeEvent(e, s.maxEventBytes); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.publisher.Publish(ctx, e); err != nil {
		return safeError("publish", errPublisher, err)
	}
	return nil
}
