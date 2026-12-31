package broadcast

import (
	"reflect"
	"time"

	"github.com/go-hypercube/go-hypercube/observe"
)

// Options configures the synchronous validating service. Typed numeric zeros
// select defaults; negative values are invalid. Publisher is required.
type Options struct {
	// Instrumentation receives value-only publication telemetry.
	Instrumentation observe.Instrumentation
	// Publisher is borrowed, context-cooperative, and safe for concurrent calls.
	Publisher Publisher
	// Timeout is the upper bound on each publication, including submission.
	Timeout time.Duration
	// MaxEventBytes bounds the complete canonical serialized envelope.
	MaxEventBytes int
}

// DefaultOptions returns limits without selecting or creating a publisher.
func DefaultOptions() Options { return Options{Timeout: 10 * time.Second, MaxEventBytes: 65536} }

// FanoutOptions bounds establishment, operations and aggregate session queues.
// A timeout never becomes the lifetime of an idle subscription.
type FanoutOptions struct {
	// Instrumentation receives value-only backend operation telemetry.
	Instrumentation observe.Instrumentation
	// Namespace is a required deployment identifier, never a permission.
	Namespace string
	// Timeout bounds establishment, gate acquisition and backend changes.
	Timeout time.Duration
	// MaxEventBytes bounds each full event, including its envelope.
	MaxEventBytes int
	// BufferEvents bounds retained event count for a session.
	BufferEvents int
	// BufferBytes bounds retained serialized bytes across the whole session.
	BufferBytes int
}

// DefaultFanoutOptions returns limits; applications must provide a namespace.
func DefaultFanoutOptions() FanoutOptions {
	return FanoutOptions{Timeout: 10 * time.Second, MaxEventBytes: 65536, BufferEvents: 256, BufferBytes: 4194304}
}

// Normalize validates and completes typed zero defaults for driver constructors.
// BufferBytes must hold at least one maximum-sized event. It performs no I/O.
func (o FanoutOptions) Normalize() (FanoutOptions, error) {
	if !validName(o.Namespace, 64) || o.Timeout < 0 || o.MaxEventBytes < 0 || o.BufferEvents < 0 || o.BufferBytes < 0 {
		return o, ErrInvalidOptions
	}
	d := DefaultFanoutOptions()
	if o.Timeout == 0 {
		o.Timeout = d.Timeout
	}
	if o.MaxEventBytes == 0 {
		o.MaxEventBytes = d.MaxEventBytes
	}
	if o.BufferEvents == 0 {
		o.BufferEvents = d.BufferEvents
	}
	if o.BufferBytes == 0 {
		o.BufferBytes = d.BufferBytes
	}
	if o.BufferBytes < o.MaxEventBytes {
		return o, ErrInvalidOptions
	}
	return o, nil
}

// nilValue recognizes nil interfaces and typed nil collaborators without calls.
func nilValue(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}
