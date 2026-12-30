package broadcast

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"strings"
	"testing"

	"github.com/go-hypercube/go-hypercube/observe"
)

// propagationObserver verifies carrier extraction before consumer creation.
type (
	propagationObserver struct {
		extracted bool
		started   bool
		ended     bool
		omitted   bool
	}
	// propagationScope records successful completion of the consumer.
	propagationScope struct{ observer *propagationObserver }
	// propagationKey isolates trace values used by this fixture.
	propagationKey struct{}
)

// Start verifies extraction runs first and preserves the parent context.
func (o *propagationObserver) Start(ctx context.Context, op observe.Operation) (context.Context, observe.Scope) {
	o.started = op.Kind == observe.KindConsumer && o.extracted
	return ctx, &propagationScope{o}
}

// Inject supplies stable trace metadata.
func (*propagationObserver) Inject(_ context.Context, c map[string]string) {
	c["traceparent"] = "parent"
}

// Extract returns a descendant carrying remote metadata.
func (o *propagationObserver) Extract(ctx context.Context, c map[string]string) context.Context {
	o.extracted = c["traceparent"] == "parent"
	return context.WithValue(ctx, propagationKey{}, "remote")
}

// Event ignores stage callbacks.
func (s *propagationScope) Event(stage observe.Stage) {
	if stage.Name == "carrier.omitted" && stage.Outcome == observe.OutcomeSkipped {
		s.observer.omitted = true
	}
}

// End records the successful handler outcome.
func (s *propagationScope) End(r observe.Result) {
	s.observer.ended = r.Outcome == observe.OutcomeSuccess
}

// TestCarrierCodec verifies isolation, malformed metadata tolerance, and optional size fallback.
func TestCarrierCodec(t *testing.T) {
	e := completed()
	e.Carrier = map[string]string{"traceparent": "parent"}
	clone := e.Clone()
	clone.Carrier["traceparent"] = "other"
	if e.Carrier["traceparent"] != "parent" {
		t.Fatal("carrier alias")
	}
	raw, err := EncodeEvent(e, 65536)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeEvent(raw, 65536)
	if err != nil || !maps.Equal(decoded.Carrier, e.Carrier) {
		t.Fatal(decoded, err)
	}
	base := e
	base.Carrier = nil
	business, _ := EncodeEvent(base, 65536)
	raw, err = EncodeEvent(e, len(business))
	if err != nil || !bytes.Equal(raw, business) {
		t.Fatal("optional carrier invalidated business event", err)
	}
	for _, carrier := range []string{`null`, `[]`, `"bad"`, `{"traceparent":1}`, `{"traceparent":"parent","tracestate":1}`, `{"baggage":"private"}`, `{"traceparent":"` + strings.Repeat("a", MaxCarrierBytes) + `"}`} {
		raw = append(bytes.Clone(business[:len(business)-1]), []byte(`,"carrier":`+carrier+`}`)...)
		got, err := DecodeEvent(raw, 65536)
		if err != nil || len(got.Carrier) != 0 || !bytes.Equal(got.Data, e.Data) {
			t.Fatalf("invalid optional carrier affected business: %s %v", carrier, err)
		}
	}
	// Valid business fields still retain strict duplicate rejection.
	raw = append(bytes.Clone(business[:len(business)-1]), []byte(`,"carrier":{},"Carrier":{}}`)...)
	if _, err = DecodeEvent(raw, 65536); err == nil {
		t.Fatal("duplicate metadata fields accepted")
	}
}

// TestProcessEventPropagation verifies extraction and scope ownership without payload attributes.
func TestProcessEventPropagation(t *testing.T) {
	o := &propagationObserver{}
	e := completed()
	e.Carrier = map[string]string{"traceparent": "parent"}
	err := ProcessEvent(t.Context(), o, e, func(ctx context.Context, got Event) error {
		if ctx.Value(propagationKey{}) != "remote" || !json.Valid(got.Data) {
			t.Fatal("handler lost remote context/business payload")
		}
		return nil
	})
	if err != nil || !o.extracted || !o.started || !o.ended {
		t.Fatal(err, o)
	}
}

// TestServiceCarrierOmissionPreservesBusinessData verifies the validating publisher uses the wire decision.
func TestServiceCarrierOmissionPreservesBusinessData(t *testing.T) {
	e := completed()
	e.Data = []byte(`{ "private": 1 }`)
	base, err := EncodeEvent(e, 65536)
	if err != nil {
		t.Fatal(err)
	}
	var published Event
	observer := &propagationObserver{}
	s, err := NewService(Options{Instrumentation: observer, MaxEventBytes: len(base), Publisher: PublisherFunc(func(_ context.Context, got Event) error { published = got; return nil })})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Publish(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	if !observer.omitted || len(published.Carrier) != 0 || !bytes.Equal(published.Data, e.Data) {
		t.Fatal("metadata fallback changed business bytes")
	}
}

// TestCarrierDecodePreservesDataBytes keeps optional metadata separate from business JSON.
func TestCarrierDecodePreservesDataBytes(t *testing.T) {
	raw := []byte(`{"id":"id-1","channel":"room:1","name":"changed","time":"2026-12-17T00:00:00Z","data":{ "x": 1 },"carrier":"invalid"}`)
	e, err := DecodeEvent(raw, 65536)
	if err != nil || string(e.Data) != `{ "x": 1 }` || len(e.Carrier) != 0 {
		t.Fatal(e, err)
	}
}
