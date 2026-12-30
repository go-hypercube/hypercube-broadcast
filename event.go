package broadcast

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"maps"
	"time"
	"unicode/utf8"
)

// Event is a completed envelope addressing exactly one channel. Callers must not
// mutate Data concurrently with publication; they may reuse it after return.
type Event struct {
	// Carrier contains optional bounded backend trace metadata; browser frames omit it.
	Carrier map[string]string `json:"carrier,omitempty"`
	// ID is an application correlation identifier, not a replay/deduplication key.
	ID string `json:"id"`
	// Channel is an exact logical destination, never a wildcard or permission.
	Channel string `json:"channel"`
	// Name identifies the application event type.
	Name string `json:"name"`
	// Time records the event timestamp; a completed event has a nonzero value.
	Time time.Time `json:"time"`
	// Data is a valid UTF-8 JSON value; null is permitted, absent data is not.
	Data json.RawMessage `json:"data"`
}

// Validate checks a completed envelope without completing missing fields.
func (e Event) Validate() error {
	if !validID(e.ID) || !validName(e.Channel, 200) || !validName(e.Name, 128) || e.Time.IsZero() || !utf8.Valid(e.Data) || !json.Valid(e.Data) {
		return ErrInvalidEvent
	}
	if _, err := e.Time.MarshalJSON(); err != nil {
		return safeError("validate timestamp", ErrInvalidEvent, err)
	}
	return nil
}

// Clone returns an envelope with independently owned Data, preserving nil.
func (e Event) Clone() Event {
	e.Data = bytes.Clone(e.Data)
	e.Carrier = maps.Clone(e.Carrier)
	return e
}

// validID checks the restricted ASCII correlation grammar.
func validID(s string) bool {
	if len(s) == 0 || len(s) > 128 {
		return false
	}
	for i := range len(s) {
		b := s[i]
		if !alphaNumeric(b) && b != '_' && b != '-' {
			return false
		}
	}
	return true
}

// validName checks the shared channel/name/namespace ASCII grammar.
func validName(s string, max int) bool {
	if len(s) == 0 || len(s) > max || !alphaNumeric(s[0]) {
		return false
	}
	for i := range len(s) {
		b := s[i]
		if !alphaNumeric(b) && b != '.' && b != '_' && b != ':' && b != '-' {
			return false
		}
	}
	return true
}

// alphaNumeric accepts only ASCII letters and digits.
func alphaNumeric(b byte) bool {
	return b >= 'A' && b <= 'Z' || b >= 'a' && b <= 'z' || b >= '0' && b <= '9'
}

// ChannelTopic encodes deployment namespace and exact channel as unpadded
// base64url components. Namespaces isolate deployments, never authorize users.
func ChannelTopic(namespace, channel string) (string, error) {
	if !validName(namespace, 64) {
		return "", ErrInvalidOptions
	}
	if !validName(channel, 200) {
		return "", ErrInvalidEvent
	}
	return "hypercube.broadcast.v1." + base64.RawURLEncoding.EncodeToString([]byte(namespace)) + "." + base64.RawURLEncoding.EncodeToString([]byte(channel)), nil
}
