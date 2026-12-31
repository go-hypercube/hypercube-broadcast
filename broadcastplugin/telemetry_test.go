package broadcastplugin

import (
	"context"
	"testing"

	"github.com/go-hypercube/go-hypercube/observe"
)

// relayContextKey isolates observer-returned values in this regression fixture.
type (
	relayContextKey struct{}
	// relayObserver returns descendants through the plugin-default relay.
	relayObserver struct{}
)

// Start adds observer values without changing cancellation or deadlines.
func (relayObserver) Start(ctx context.Context, _ observe.Operation) (context.Context, observe.Scope) {
	return context.WithValue(ctx, relayContextKey{}, "started"), nil
}

// Inject writes fixture propagation metadata into the provided carrier.
func (relayObserver) Inject(_ context.Context, carrier map[string]string) {
	carrier["traceparent"] = "parent"
}

// Extract adds remote observer values to the provided context.
func (relayObserver) Extract(ctx context.Context, _ map[string]string) context.Context {
	return context.WithValue(ctx, relayContextKey{}, "extracted")
}

// TestPluginDefaultRelayPreservesObserverContext ensures the public safety helper owns validation once.
func TestPluginDefaultRelayPreservesObserverContext(t *testing.T) {
	relay := &instrumentationRelay{}
	relay.bind(relayObserver{})
	ctx, scope := observe.Start(t.Context(), relay, observe.Operation{Component: "broadcast", Name: "publish", Kind: observe.KindProducer})
	defer scope.End(observe.Result{Outcome: observe.OutcomeSuccess})
	if ctx.Value(relayContextKey{}) != "started" {
		t.Fatal("relay discarded started observer context")
	}
	ctx = observe.Extract(t.Context(), relay, map[string]string{"traceparent": "parent"})
	if ctx.Value(relayContextKey{}) != "extracted" {
		t.Fatal("relay discarded extracted observer context")
	}
	carrier := map[string]string{}
	observe.Inject(ctx, relay, carrier)
	if carrier["traceparent"] != "parent" {
		t.Fatal("relay discarded injected carrier")
	}
}
