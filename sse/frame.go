package sse

import (
	"encoding/json"
	"strconv"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

func broadcastFrame(e broadcast.Event, limit int) ([]byte, error) {
	e.Carrier = nil
	raw, err := broadcast.EncodeEvent(e, limit)
	if err != nil {
		return nil, err
	}
	frame := make([]byte, 0, len(raw)+len(e.ID)+32)
	frame = append(frame, "event: broadcast\nid: "...)
	frame = append(frame, e.ID...)
	frame = append(frame, "\ndata: "...)
	frame = append(frame, raw...)
	frame = append(frame, '\n', '\n')
	return frame, nil
}

func readyFrame(retry time.Duration) []byte {
	// Division before rounding avoids overflowing the largest positive duration.
	ms := retry / time.Millisecond
	if retry%time.Millisecond != 0 {
		ms++
	}
	return []byte("retry: " + strconv.FormatInt(int64(ms), 10) + "\n\nevent: stream.ready\ndata: {\"replay\":false}\n\n")
}

func controlFrame(kind, reason string) []byte {
	// Callers supply only fixed protocol names/reasons, never diagnostic strings.
	raw, _ := json.Marshal(struct {
		Reason string `json:"reason"`
	}{reason})
	return []byte("event: " + kind + "\ndata: " + string(raw) + "\n\n")
}
