package websocket

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
)

func TestNewValidatesWithoutIO(t *testing.T) {
	f := testkit.NewFanout()
	if _, err := New(f, policies()); err != nil {
		t.Fatal(err)
	}
	if len(f.History()) != 0 {
		t.Fatal("constructor performed I/O")
	}
	for _, fanout := range []broadcast.Fanout{nil, (*testkit.Fanout)(nil)} {
		if _, err := New(fanout, policies()); !errors.Is(err, broadcast.ErrInvalidOptions) {
			t.Fatal(err)
		}
	}
	if _, err := New(f, Options{}); !errors.Is(err, broadcast.ErrInvalidOptions) {
		t.Fatal(err)
	}
}

func TestHandlerOptionPair(t *testing.T) {
	o := policies()
	o.AuthorizeMessage = func(context.Context, Identity, Request) error { return nil }
	for _, handler := range []MessageHandler{MessageHandlerFunc(nil), (*MessageHandlerFunc)(nil)} {
		o.Handler = handler
		if _, err := New(testkit.NewFanout(), o); !errors.Is(err, broadcast.ErrInvalidOptions) {
			t.Fatal("typed nil handler", err)
		}
	}
	o.Handler = MessageHandlerFunc(func(context.Context, Identity, Request) (json.RawMessage, error) { return []byte(`null`), nil })
	if _, err := New(testkit.NewFanout(), o); err != nil {
		t.Fatal(err)
	}
}
