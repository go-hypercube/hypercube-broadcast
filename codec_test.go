package broadcast

import (
	"bytes"
	"errors"
	"testing"
)

func TestCodecBoundary(t *testing.T) {
	e := completed()
	e.Data = []byte(` { "html": "<>&" } `)
	raw, err := EncodeEvent(e, 1024)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"id":"id-1","channel":"room:1","name":"changed","time":"2026-12-17T00:00:00Z","data":{"html":"\u003c\u003e\u0026"}}`
	if string(raw) != want {
		t.Fatalf("canonical: %s", raw)
	}
	if _, err = EncodeEvent(e, len(want)); err != nil {
		t.Fatal(err)
	}
	if _, err = EncodeEvent(e, len(want)-1); !errors.Is(err, ErrTooLarge) {
		t.Fatal(err)
	}
	if _, err = DecodeEvent(raw, len(want)); err != nil {
		t.Fatal(err)
	}
	if _, err = DecodeEvent(raw, len(want)-1); !errors.Is(err, ErrTooLarge) {
		t.Fatal(err)
	}
	if _, err = EncodeEvent(e, 0); !errors.Is(err, ErrInvalidOptions) {
		t.Fatal(err)
	}
	if _, err = DecodeEvent(raw, -1); !errors.Is(err, ErrInvalidOptions) {
		t.Fatal(err)
	}
}

func TestCodecUTF8AndEnvelope(t *testing.T) {
	base := []byte(`{"id":"id-1","channel":"room:1","name":"changed","time":"2026-12-17T00:00:00Z","data":null}`)
	tests := [][]byte{nil, []byte(`null`), []byte(`[]`), append(bytes.Clone(base), []byte(` {}`)...), append(bytes.Clone(base), []byte(`junk`)...), bytes.Replace(base, []byte(`"id":"id-1"`), []byte(`"id":"id-1","id":"other"`), 1), bytes.Replace(base, []byte(`"id":"id-1"`), []byte(`"id":"id-1","\u0069d":"other"`), 1), bytes.Replace(base, []byte(`"channel":"room:1"`), []byte(`"channel":"room:1","Channel":"other"`), 1), bytes.Replace(base, []byte(`null`), []byte{'"', 255, '"'}, 1)}
	for i, raw := range tests {
		if _, err := DecodeEvent(raw, 4096); !errors.Is(err, ErrInvalidEvent) {
			t.Fatalf("case %d accepted: %v", i, err)
		}
	}
	raw := append(bytes.Clone(base[:len(base)-1]), []byte(`,"future":true}  `)...)
	e, err := DecodeEvent(raw, 4096)
	if err != nil {
		t.Fatal(err)
	}
	for i := range raw {
		raw[i] = 'x'
	}
	if string(e.Data) != "null" || e.Channel != "room:1" {
		t.Fatal("decoded envelope aliases input")
	}
}
