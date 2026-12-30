package broadcast

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"time"

	"github.com/go-hypercube/go-hypercube/observe"
)

// errPublisher is a fixed printable category for arbitrary collaborator errors.
var errPublisher = errors.New("broadcast: publisher failed")

// Service validates/completes envelopes and invokes a borrowed publisher once.
// It is safe for concurrent use when the publisher is safe. It spawns no worker;
// an injected publisher that ignores context retains the call until it returns.
type Service struct {
	// instrumentation is borrowed for publication and propagation.
	instrumentation observe.Instrumentation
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
	return &Service{instrumentation: o.Instrumentation, publisher: o.Publisher, timeout: o.Timeout, maxEventBytes: o.MaxEventBytes}, nil
}

// Publish checks initial cancellation, copies Data, completes missing ID/time,
// validates the full encoded size, then submits exactly once. Observed success
// takes precedence over a racing cancellation. Callers may reuse Data on return.
func (s *Service) Publish(ctx context.Context, e Event) (err error) {
	ctx, scope, finish := startOperationScope(ctx, s.instrumentation, "publish", observe.KindProducer)
	defer finish(&err)
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	e = e.Clone()
	carrier := make(map[string]string)
	observe.Inject(ctx, s.instrumentation, carrier)
	if len(carrier) > 0 {
		e.Carrier = validCarrier(carrier)
	}
	if e.ID == "" {
		e.ID = rand.Text()
	}
	if e.Time.IsZero() {
		e.Time = time.Now().UTC()
	}
	raw, err := EncodeEvent(e, s.maxEventBytes)
	if err != nil {
		return err
	}
	if len(e.Carrier) > 0 {
		var metadata struct {
			// Carrier is the optional metadata retained by canonical encoding.
			Carrier map[string]string `json:"carrier"`
		}
		if err = json.Unmarshal(raw, &metadata); err != nil {
			return err
		}
		e.Carrier = metadata.Carrier
		if len(e.Carrier) == 0 {
			scope.Event(observe.Stage{Name: "carrier.omitted", Outcome: observe.OutcomeSkipped, ErrorClass: "size"})
		}
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.publisher.Publish(ctx, e); err != nil {
		return safeError("publish", errPublisher, err)
	}
	return nil
}
