package websocket

import broadcast "github.com/go-hypercube/hypercube-broadcast"

// broadcastFrame strips backend trace metadata before creating the browser-facing frame.
func broadcastFrame(event broadcast.Event, limit int) ([]byte, error) {
	event.Carrier = nil
	raw, err := broadcast.EncodeEvent(event, limit)
	if err != nil {
		return nil, err
	}
	data := append([]byte(`{"type":"broadcast","event":`), raw...)
	return append(data, '}'), nil
}
