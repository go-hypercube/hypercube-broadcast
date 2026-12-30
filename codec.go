package broadcast

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"unicode/utf8"
)

// EncodeEvent validates and serializes using encoding/json's compact struct
// representation in ID, Channel, Name, Time, Data order. Raw JSON is compacted;
// HTML characters and U+2028/U+2029 are escaped. Limits include the full envelope.
func EncodeEvent(e Event, maxBytes int) ([]byte, error) {
	if maxBytes <= 0 {
		return nil, ErrInvalidOptions
	}
	if err := e.Validate(); err != nil {
		return nil, err
	}
	e.Carrier = validCarrier(e.Carrier)
	raw, err := json.Marshal(e)
	if err != nil {
		return nil, safeError("encode", ErrInvalidEvent, err)
	}
	if len(raw) > maxBytes && len(e.Carrier) > 0 {
		e.Carrier = nil
		raw, err = json.Marshal(e)
		if err != nil {
			return nil, safeError("encode", ErrInvalidEvent, err)
		}
	}
	if len(raw) > maxBytes {
		return nil, ErrTooLarge
	}
	return raw, nil
}

// DecodeEvent caps ingress before parsing, requires exactly one object, rejects
// duplicate envelope fields (including escaped/case-insensitive aliases), and
// returns owned Data. Unknown fields are ignored for forward compatibility.
func DecodeEvent(raw []byte, maxBytes int) (Event, error) {
	if maxBytes <= 0 {
		return Event{}, ErrInvalidOptions
	}
	if len(raw) > maxBytes {
		return Event{}, ErrTooLarge
	}
	if !utf8.Valid(raw) {
		return Event{}, ErrInvalidEvent
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	tok, err := d.Token()
	if err != nil || tok != json.Delim('{') {
		return Event{}, ErrInvalidEvent
	}
	seen := make(map[string]bool)
	for d.More() {
		tok, err = d.Token()
		if err != nil {
			return Event{}, safeError("decode", ErrInvalidEvent, err)
		}
		key, ok := tok.(string)
		if !ok {
			return Event{}, ErrInvalidEvent
		}
		key = strings.ToLower(key)
		if seen[key] {
			return Event{}, ErrInvalidEvent
		}
		seen[key] = true
		var value json.RawMessage
		if err = d.Decode(&value); err != nil {
			return Event{}, safeError("decode", ErrInvalidEvent, err)
		}
	}
	if _, err = d.Token(); err != nil {
		return Event{}, safeError("decode", ErrInvalidEvent, err)
	}
	if _, err = d.Token(); err != io.EOF {
		return Event{}, ErrInvalidEvent
	}
	var e Event
	// The raw shadow field keeps optional metadata independent of business decoding.
	// In particular, decoding must preserve the exact owned Data bytes.
	wire := struct {
		// Event receives promoted business fields, preserving normal JSON decoding.
		*Event
		// Carrier shadows Event.Carrier so malformed optional values cannot fail decoding.
		Carrier json.RawMessage `json:"carrier"`
	}{Event: &e}
	if err = json.Unmarshal(raw, &wire); err != nil {
		return Event{}, safeError("decode", ErrInvalidEvent, err)
	}
	var carrier map[string]string
	if json.Unmarshal(wire.Carrier, &carrier) != nil {
		carrier = nil
	}
	if err = e.Validate(); err != nil {
		return Event{}, err
	}
	e.Carrier = validCarrier(carrier)
	return e.Clone(), nil
}
