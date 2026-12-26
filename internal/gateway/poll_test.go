package gateway

import (
	"context"
	"errors"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
)

func TestClientPollAndWake(t *testing.T) {
	b := testkit.NewFanout()
	e := running(t, b, policies())
	c := admit(t, e, "room.1")
	if _, ok, err := c.Poll(); ok || err != nil {
		t.Fatal(ok, err)
	}
	if err := b.Publish(t.Context(), event("room.1")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-c.Wake():
	case <-time.After(time.Second):
		t.Fatal("missing wake")
	}
	got, ok, err := c.Poll()
	if !ok || err != nil || got.Channel != "room.1" {
		t.Fatal(got, ok, err)
	}
	if _, ok, err = c.Poll(); ok || err != nil {
		t.Fatal(ok, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err = c.Close(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-c.Done():
	default:
		t.Fatal("missing terminal signal")
	}
	if _, _, err = c.Poll(); !errors.Is(err, broadcast.ErrClosed) {
		t.Fatal(err)
	}
}
