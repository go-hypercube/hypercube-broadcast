package broadcast

import "context"

// Publisher submits one completed event per call without automatic retries.
// Implementations must honor context cancellation and may not retain caller Data
// after return. A successful call acknowledges submission, never delivery.
type Publisher interface {
	// Publish submits exactly one completed event under the supplied budget.
	Publish(context.Context, Event) error
}

// PublisherFunc adapts a context-cooperative function to Publisher.
type PublisherFunc func(context.Context, Event) error

// Publish invokes the adapted function once. A nil function is invalid.
func (f PublisherFunc) Publish(ctx context.Context, e Event) error {
	if f == nil {
		return ErrInvalidOptions
	}
	return f(ctx, e)
}

// Fanout owns publishing and independent exact-channel subscription sessions.
// Close prevents admission, interrupts operations and joins owned work. Repeated
// Close may continue a join that exceeded a previous caller's budget.
type Fanout interface {
	Publisher
	// Open establishes a session; ctx remains its entire lifetime, while the
	// configured timeout independently bounds establishment.
	Open(context.Context) (Subscription, error)
	// Close interrupts and joins all owned resources within ctx's budget.
	Close(context.Context) error
}

// Subscription has one Receive caller, with concurrent serialized changes and
// Close. A failed/canceled/ambiguous change invalidates the entire session.
// Terminal errors take precedence over queued events. Canceling a Receive call
// alone leaves the session usable. Each delivered event owns its Data.
type Subscription interface {
	// Subscribe validates all channels, deduplicates and waits for every exact
	// backend acknowledgment. Empty changes and existing memberships are no-ops.
	Subscribe(context.Context, ...string) error
	// Unsubscribe waits for every exact removal acknowledgment, idempotently.
	Unsubscribe(context.Context, ...string) error
	// Receive waits for an event or terminal/context error without changing life.
	Receive(context.Context) (Event, error)
	// Close invalidates and joins this session within the caller's budget.
	Close(context.Context) error
}
