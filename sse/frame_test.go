package sse

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

func event() broadcast.Event {
	return broadcast.Event{ID: "abc123", Channel: "orders.42", Name: "order.shipped", Time: time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC), Data: json.RawMessage(`{"status":"shipped"}`)}
}

func TestSSEFrames(t *testing.T) {
	b, err := broadcastFrame(event(), 65536)
	if err != nil {
		t.Fatal(err)
	}
	want := "event: broadcast\nid: abc123\ndata: {\"id\":\"abc123\",\"channel\":\"orders.42\",\"name\":\"order.shipped\",\"time\":\"2026-12-17T12:00:00Z\",\"data\":{\"status\":\"shipped\"}}\n\n"
	if string(b) != want {
		t.Fatalf("%q", b)
	}
	if string(readyFrame(3000000001)) != "retry: 3001\n\nevent: stream.ready\ndata: {\"replay\":false}\n\n" {
		t.Fatalf("%q", readyFrame(3000000001))
	}
	for _, kind := range []string{"stream.reset", "stream.end"} {
		b = controlFrame(kind, "forbidden")
		if bytes.Contains(b, []byte("\nid:")) || !bytes.HasSuffix(b, []byte("\n\n")) {
			t.Fatal(string(b))
		}
	}
	if _, err = broadcastFrame(event(), 1); err == nil {
		t.Fatal("size limit ignored")
	}
}

func TestSSEJSONCannotInjectFrames(t *testing.T) {
	e := event()
	e.Data = json.RawMessage(`{"text":"مرحبا\n\nevent: injected\nid: bad\r\n"}`)
	b, err := broadcastFrame(e, 65536)
	if err != nil || !utf8.Valid(b) {
		t.Fatal(err)
	}
	if bytes.Count(b, []byte("\n\n")) != 1 || strings.Contains(string(b), "\nevent: injected") {
		t.Fatalf("injection: %q", b)
	}
	e.ID = "bad\nid: injected"
	if _, err = broadcastFrame(e, 65536); err == nil {
		t.Fatal("invalid ID accepted")
	}
}

// TestFrameOmitsBackendCarrier verifies backend metadata cannot reach the browser.
func TestFrameOmitsBackendCarrier(t *testing.T) {
	e := event()
	e.Carrier = map[string]string{"traceparent": "private-trace"}
	frame, err := broadcastFrame(e, 65536)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(frame, []byte("carrier")) || bytes.Contains(frame, []byte("private-trace")) {
		t.Fatal("backend carrier exposed")
	}
	if e.Carrier["traceparent"] != "private-trace" {
		t.Fatal("frame changed backend envelope")
	}
}
