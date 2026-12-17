package broadcast

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

// completed returns a fixed valid envelope for contract tests.
func completed() Event {
	return Event{ID: "id-1", Channel: "room:1", Name: "changed", Time: time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC), Data: json.RawMessage(`null`)}
}

func TestEventValidate(t *testing.T) {
	tests := []struct {
		name  string
		edit  func(*Event)
		valid bool
	}{
		{"null", func(*Event) {}, true},
		{"empty ID", func(e *Event) { e.ID = "" }, false},
		{"ID length", func(e *Event) { e.ID = strings.Repeat("a", 128) }, true},
		{"ID too long", func(e *Event) { e.ID = strings.Repeat("a", 129) }, false},
		{"ID punctuation", func(e *Event) { e.ID = "a.b" }, false},
		{"channel length", func(e *Event) { e.Channel = strings.Repeat("a", 200) }, true},
		{"channel too long", func(e *Event) { e.Channel = strings.Repeat("a", 201) }, false},
		{"empty channel", func(e *Event) { e.Channel = "" }, false},
		{"channel initial", func(e *Event) { e.Channel = "_a" }, false},
		{"wildcard", func(e *Event) { e.Channel = "a*" }, false},
		{"valid grammar", func(e *Event) { e.Channel = "A1._:-z"; e.Name = "A1._:-z" }, true},
		{"name length", func(e *Event) { e.Name = strings.Repeat("a", 128) }, true},
		{"name too long", func(e *Event) { e.Name = strings.Repeat("a", 129) }, false},
		{"empty name", func(e *Event) { e.Name = "" }, false},
		{"unicode", func(e *Event) { e.Name = "café" }, false},
		{"zero time", func(e *Event) { e.Time = time.Time{} }, false},
		{"unencodable time", func(e *Event) { e.Time = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC) }, false},
		{"empty data", func(e *Event) { e.Data = nil }, false},
		{"invalid JSON", func(e *Event) { e.Data = []byte(`{"a":`) }, false},
		{"invalid UTF8", func(e *Event) { e.Data = []byte{'"', 0xff, '"'} }, false},
		{"JSON string", func(e *Event) { e.Data = []byte(`"hello"`) }, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := completed()
			tt.edit(&e)
			err := e.Validate()
			if tt.valid && err != nil {
				t.Fatal(err)
			}
			if !tt.valid && !errors.Is(err, ErrInvalidEvent) {
				t.Fatalf("want invalid event, got %v", err)
			}
		})
	}
}

func TestEventClone(t *testing.T) {
	e := completed()
	e.Data = []byte(`{"x":1}`)
	c := e.Clone()
	c.Data[5] = '2'
	if string(e.Data) != `{"x":1}` {
		t.Fatal("clone aliases original")
	}
	if c.ID != e.ID || c.Time != e.Time {
		t.Fatal("clone lost envelope")
	}
	if (Event{}).Clone().Data != nil {
		t.Fatal("nil became allocated")
	}
}

func TestChannelTopic(t *testing.T) {
	topic, err := ChannelTopic("app", "room:1")
	if err != nil || topic != "hypercube.broadcast.v1.YXBw.cm9vbTox" {
		t.Fatalf("%s %v", topic, err)
	}
	a, _ := ChannelTopic("a.b", "c")
	b, _ := ChannelTopic("a", "b.c")
	if a == b {
		t.Fatal("namespace collision")
	}
	for _, ns := range []string{"", strings.Repeat("a", 65), "*"} {
		if _, err := ChannelTopic(ns, "room"); !errors.Is(err, ErrInvalidOptions) {
			t.Fatal("invalid namespace accepted")
		}
	}
	if _, err := ChannelTopic("app", "room*"); !errors.Is(err, ErrInvalidEvent) {
		t.Fatal("invalid channel accepted")
	}
}
