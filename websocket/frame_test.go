package websocket

import (
	"bytes"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// TestFrameOmitsBackendCarrier verifies backend metadata cannot reach the browser.
func TestFrameOmitsBackendCarrier(t *testing.T) {
	e := broadcast.Event{ID: "event", Channel: "room:1", Name: "changed", Time: time.Now(), Data: []byte(`null`), Carrier: map[string]string{"traceparent": "private-trace"}}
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
