package broadcast

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/go-hypercube/go-hypercube/observe"
)

// MaxCarrierBytes bounds the complete serialized optional trace carrier.
const MaxCarrierBytes = 4096

// validCarrier ignores malformed, non-trace, or oversized optional metadata.
func validCarrier(carrier map[string]string) map[string]string {
	if len(carrier) == 0 || len(carrier) > 2 {
		return nil
	}
	size := 0
	for key, value := range carrier {
		size += len(key) + len(value)
		if size > MaxCarrierBytes {
			return nil
		}
		if key != "traceparent" && key != "tracestate" {
			return nil
		}
		if value == "" || !utf8.ValidString(value) || strings.ContainsAny(value, "\x00\r\n") {
			return nil
		}
	}
	raw, err := json.Marshal(carrier)
	if err != nil || len(raw) > MaxCarrierBytes {
		return nil
	}
	return carrier
}

// StartOperation starts a fixed-name broadcast operation and a directly deferred completion callback.
// Backends use this helper to share panic isolation and bounded outcome labels.
func StartOperation(ctx context.Context, instrumentation observe.Instrumentation, name, kind string) (context.Context, func(*error)) {
	ctx, _, finish := startOperationScope(ctx, instrumentation, name, kind)
	return ctx, finish
}

// startOperationScope exposes the live scope for fixed propagation stages.
func startOperationScope(ctx context.Context, instrumentation observe.Instrumentation, name, kind string) (context.Context, observe.Scope, func(*error)) {
	ctx, scope := observe.Start(ctx, instrumentation, observe.Operation{Component: "broadcast", Name: name, Kind: kind})
	return ctx, scope, func(result *error) {
		if value := recover(); value != nil {
			scope.End(observe.Result{Outcome: observe.OutcomeError, ErrorClass: "panic"})
			panic(value)
		}
		outcome := observe.OutcomeSuccess
		if *result != nil {
			outcome = observe.OutcomeError
			if telemetryErrorIs(*result, ErrRejected) {
				outcome = "rejected"
			}
		}
		scope.End(observe.Result{Outcome: outcome, ErrorClass: observe.Classify(*result)})
	}
}

// ProcessEvent extracts backend propagation metadata before starting one consumer operation.
// Manual subscribers should invoke their handler here; the caller owns cancellation.
func ProcessEvent(ctx context.Context, instrumentation observe.Instrumentation, event Event, handler func(context.Context, Event) error) (err error) {
	ctx = observe.Extract(ctx, instrumentation, validCarrier(event.Carrier))
	ctx, finish := StartOperation(ctx, instrumentation, "process", observe.KindConsumer)
	defer finish(&err)
	if handler == nil {
		return ErrInvalidOptions
	}
	return handler(ctx, event)
}

// telemetryErrorIs protects optional classification from custom matcher panics.
func telemetryErrorIs(err, target error) (matched bool) {
	defer func() { _ = recover() }()
	return errors.Is(err, target)
}
