package websocket

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"unicode/utf8"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

const (
	subprotocol        = "hypercube.broadcast.v1"
	maxSequence uint64 = 9007199254740991
)

type command struct {
	bytes    int
	Type     string          `json:"type"`
	ID       string          `json:"id"`
	Action   string          `json:"action,omitempty"`
	Data     json.RawMessage `json:"data,omitempty"`
	Channels []string        `json:"channels,omitempty"`
}

func controlLimit(channels int) (int, error) {
	if channels <= 0 || channels > (int(^uint(0)>>1)-256)/203 {
		return 0, broadcast.ErrInvalidOptions
	}
	return max(8192, 256+203*channels), nil
}

// strictValue rejects duplicate keys recursively, including escaped spellings.
// Depth is bounded below encoding/json's limit to cap recursive stack work.
func strictValue(d *json.Decoder, depth int) error {
	if depth > 128 {
		return ErrInvalidMessage
	}
	tok, err := d.Token()
	if err != nil {
		return ErrInvalidMessage
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := make(map[string]struct{})
		for d.More() {
			k, err := d.Token()
			if err != nil {
				return ErrInvalidMessage
			}
			key, ok := k.(string)
			if !ok {
				return ErrInvalidMessage
			}
			if _, ok = seen[key]; ok {
				return ErrInvalidMessage
			}
			seen[key] = struct{}{}
			if err = strictValue(d, depth+1); err != nil {
				return err
			}
		}
	case '[':
		for d.More() {
			if err = strictValue(d, depth+1); err != nil {
				return err
			}
		}
	default:
		return ErrInvalidMessage
	}
	_, err = d.Token()
	if err != nil {
		return ErrInvalidMessage
	}
	return nil
}

func decodeCommand(raw []byte, next uint64, o Options) (command, error) {
	var c command
	if len(raw) > o.MaxMessageBytes || !utf8.Valid(raw) {
		return c, ErrInvalidMessage
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if err := strictValue(d, 0); err != nil {
		return c, ErrInvalidMessage
	}
	if _, err := d.Token(); err != io.EOF {
		return c, ErrInvalidMessage
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return c, ErrInvalidMessage
	}
	d = json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(&c); err != nil {
		return c, ErrInvalidMessage
	}

	// encoding/json matches struct fields case-insensitively; this protocol does
	// not. Check exact wire keys independently of that decoder convenience.
	for key := range fields {
		allowed := key == "type" || key == "id" || (c.Type == "request" && (key == "action" || key == "data")) || ((c.Type == "subscribe" || c.Type == "unsubscribe") && key == "channels")
		if !allowed {
			return c, ErrInvalidMessage
		}
	}
	n, err := strconv.ParseUint(c.ID, 10, 64)
	if err != nil || n == 0 || n > maxSequence || n != next || strconv.FormatUint(n, 10) != c.ID {
		return c, ErrInvalidMessage
	}
	switch c.Type {
	case "request":
		if len(fields) != 4 || !validName(c.Action, 128) || len(c.Data) == 0 {
			return c, ErrInvalidMessage
		}
	case "subscribe", "unsubscribe":
		if len(fields) != 3 || len(c.Channels) == 0 || len(c.Channels) > o.MaxChannelsPerConnection {
			return c, ErrInvalidMessage
		}
		unique := make([]string, 0, len(c.Channels))
		seen := map[string]bool{}
		for _, ch := range c.Channels {
			if !validName(ch, 200) {
				return c, ErrInvalidMessage
			}
			if !seen[ch] {
				unique = append(unique, ch)
				seen[ch] = true
			}
		}
		c.Channels = unique
	default:
		return c, ErrInvalidMessage
	}
	c.Data = bytes.Clone(c.Data)
	return c, nil
}

func validName(s string, limit int) bool {
	if len(s) == 0 || len(s) > limit {
		return false
	}
	for i, b := range []byte(s) {
		allowed := b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' || i > 0 && (b == '.' || b == '_' || b == ':' || b == '-')
		if !allowed {
			return false
		}
	}
	return true
}

func encodeResult(id string, data json.RawMessage, limit int) ([]byte, error) {
	if !utf8.Valid(data) || !json.Valid(data) {
		return nil, ErrInvalidMessage
	}
	frame, err := json.Marshal(struct {
		Type string          `json:"type"`
		ID   string          `json:"id"`
		Data json.RawMessage `json:"data"`
	}{"result", id, data})
	if err != nil || len(frame) > limit {
		return nil, ErrInvalidMessage
	}
	return frame, nil
}

func encodeError(id string, cause error, limit int) []byte {
	code, message, outcome := "request_failed", "Request outcome is unknown", "unknown"
	var safe *ClientError
	switch {
	case errors.Is(cause, context.Canceled) || errors.Is(cause, context.DeadlineExceeded) || errors.Is(cause, broadcast.ErrUnavailable):
	case errors.Is(cause, ErrUnknownAction):
		code, message, outcome = "unknown_action", "Action is unavailable", "rejected"
	case errors.As(cause, &safe) && validClientError(safe):
		code, message, outcome = safe.Code, safe.Message, "rejected"
	}
	return encodeErrorFields(id, code, message, outcome, limit)
}

func encodeUnknown(id, code, message string, limit int) []byte {
	return encodeErrorFields(id, code, message, "unknown", limit)
}

func encodeErrorFields(id, code, message, outcome string, limit int) []byte {
	frame, err := json.Marshal(struct {
		Type  string `json:"type"`
		ID    string `json:"id"`
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
			Outcome string `json:"outcome"`
		} `json:"error"`
	}{Type: "error", ID: id, Error: struct {
		Code    string `json:"code"`
		Message string `json:"message"`
		Outcome string `json:"outcome"`
	}{code, message, outcome}})
	if err != nil || len(frame) > limit {
		return nil
	}
	return frame
}
