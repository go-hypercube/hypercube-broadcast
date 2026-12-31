// Package gateway owns transport-neutral identity, bounded subscriptions and
// connection lifetimes. HTTP adapters supply framing and network writers.
package gateway

import (
	"context"
	"net/http"
	"reflect"
	"time"

	"github.com/go-hypercube/go-hypercube/observe"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/httpgate"
	"github.com/go-hypercube/hypercube-broadcast/stream"
)

// Options contains only shared policy/resource/lifecycle limits. OperationTimeout
// bounds registry mutations; Open receives a full session lifetime and its
// borrowed Fanout must independently bound establishment as its contract requires.
type Options struct {
	// Instrumentation receives value-only gateway processing and delivery telemetry.
	Instrumentation                                                                                     observe.Instrumentation
	Authenticate                                                                                        stream.AuthenticateFunc
	Authorize                                                                                           stream.AuthorizeFunc
	CheckOrigin                                                                                         func(context.Context, *http.Request) error
	OnHealth                                                                                            func(context.Context, stream.Health)
	Reauthorization                                                                                     stream.ReauthorizationMode
	RecheckInterval, CallbackTimeout, MaxConnectionLifetime, ShutdownTimeout                            time.Duration
	ReconnectMinDelay, ReconnectMaxDelay, OperationTimeout                                              time.Duration
	MaxEventBytes, ClientBufferEvents, ClientBufferBytes                                                int
	MaxConnections, MaxConnectionsPerIdentity, MaxChannelsPerConnection, MaxActiveChannels, MaxURLBytes int
	AllowEmptyChannels                                                                                  bool
	clock                                                                                               timerClock // clock and random are private deterministic supervisor dependencies.
	random                                                                                              func(int64) int64
}

// DefaultOptions does not install identity/authorization collaborators.
func DefaultOptions() Options {
	return Options{Reauthorization: stream.ReauthorizeEveryEvent, RecheckInterval: 30 * time.Second, CallbackTimeout: 5 * time.Second, MaxConnectionLifetime: 30 * time.Minute, ShutdownTimeout: 10 * time.Second, ReconnectMinDelay: 250 * time.Millisecond, ReconnectMaxDelay: 30 * time.Second, OperationTimeout: 10 * time.Second, MaxEventBytes: 65536, ClientBufferEvents: 64, ClientBufferBytes: 1048576, MaxConnections: 256, MaxConnectionsPerIdentity: 8, MaxChannelsPerConnection: 32, MaxActiveChannels: 1024, MaxURLBytes: 8192}
}

func normalize(o Options) (Options, error) {
	if o.Authenticate == nil || o.Authorize == nil {
		return o, broadcast.ErrInvalidOptions
	}
	d := DefaultOptions()
	for _, pair := range []struct {
		value    *time.Duration
		fallback time.Duration
	}{{&o.RecheckInterval, d.RecheckInterval}, {&o.CallbackTimeout, d.CallbackTimeout}, {&o.MaxConnectionLifetime, d.MaxConnectionLifetime}, {&o.ShutdownTimeout, d.ShutdownTimeout}, {&o.ReconnectMinDelay, d.ReconnectMinDelay}, {&o.ReconnectMaxDelay, d.ReconnectMaxDelay}, {&o.OperationTimeout, d.OperationTimeout}} {
		if *pair.value < 0 {
			return o, broadcast.ErrInvalidOptions
		}
		if *pair.value == 0 {
			*pair.value = pair.fallback
		}
	}
	for _, pair := range []struct {
		value    *int
		fallback int
	}{{&o.MaxEventBytes, d.MaxEventBytes}, {&o.ClientBufferEvents, d.ClientBufferEvents}, {&o.ClientBufferBytes, d.ClientBufferBytes}, {&o.MaxConnections, d.MaxConnections}, {&o.MaxConnectionsPerIdentity, d.MaxConnectionsPerIdentity}, {&o.MaxChannelsPerConnection, d.MaxChannelsPerConnection}, {&o.MaxActiveChannels, d.MaxActiveChannels}, {&o.MaxURLBytes, d.MaxURLBytes}} {
		if *pair.value < 0 {
			return o, broadcast.ErrInvalidOptions
		}
		if *pair.value == 0 {
			*pair.value = pair.fallback
		}
	}
	if o.ClientBufferBytes < o.MaxEventBytes || o.ReconnectMinDelay > o.ReconnectMaxDelay {
		return o, broadcast.ErrInvalidOptions
	}
	if o.Reauthorization == "" {
		o.Reauthorization = d.Reauthorization
	}
	switch o.Reauthorization {
	case stream.ReauthorizeOnConnect, stream.ReauthorizePeriodic, stream.ReauthorizeEveryEvent:
	default:
		return o, broadcast.ErrInvalidOptions
	}
	if o.CheckOrigin == nil {
		o.CheckOrigin = httpgate.CheckOrigin
	}
	if o.clock == nil {
		o.clock = wallClock{}
	} else if nilValue(o.clock) {
		return o, broadcast.ErrInvalidOptions
	}
	if o.random == nil {
		o.random = randomInt64
	}
	return o, nil
}

func nilValue(f any) bool {
	if f == nil {
		return true
	}
	v := reflect.ValueOf(f)
	switch v.Kind() {
	case reflect.Pointer, reflect.Func, reflect.Map, reflect.Chan, reflect.Interface, reflect.Slice:
		return v.IsNil()
	}
	return false
}

// failure retains identity without formatting untrusted callback/backend errors.
type failure struct{ causes []error }

func (*failure) Error() string     { return "broadcast gateway: operation failed" }
func (e *failure) Unwrap() []error { return e.causes }
func safe(causes ...error) error {
	filtered := make([]error, 0, len(causes))
	for _, err := range causes {
		if err != nil {
			filtered = append(filtered, err)
		}
	}
	return &failure{filtered}
}

// linked owns and joins the cancellation callback while preserving the smaller
// caller budget. It never turns an operation budget into a client lifetime.
func linked(parent, life context.Context, limit time.Duration) (context.Context, func()) {
	ctx, cancel := context.WithTimeout(parent, limit)
	done := make(chan struct{})
	stop := context.AfterFunc(life, func() { defer close(done); cancel() })
	if life.Err() != nil {
		cancel()
	}
	return ctx, func() {
		if !stop() {
			<-done
		}
		cancel()
	}
}

func acquire(ctx context.Context, gate chan struct{}) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-gate:
		if err := ctx.Err(); err != nil {
			gate <- struct{}{}
			return err
		}
		return nil
	}
}
