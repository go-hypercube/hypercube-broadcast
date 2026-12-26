package broadcastplugin

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/go-hypercube/go-hypercube/web"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
	"github.com/go-hypercube/hypercube-broadcast/sse"
)

func policies() sse.Options {
	return sse.Options{Authenticate: func(context.Context, *http.Request) (sse.Identity, error) {
		return sse.Identity{Subject: "trusted"}, nil
	}, Authorize: func(context.Context, sse.Identity, string) error { return nil }}
}

func TestPluginRequiresFanoutAndLifetime(t *testing.T) {
	p := broadcast.PublisherFunc(func(context.Context, broadcast.Event) error { return nil })
	if _, err := New(Options{Service: broadcast.Options{Publisher: p}}); err != nil {
		t.Fatal(err)
	}
	o := policies()
	for _, bad := range []Options{{}, {Service: broadcast.Options{Publisher: p}, SSE: &o, Lifetime: t.Context()}, {Service: broadcast.Options{Publisher: testkit.NewFanout()}, SSE: &o}, {Service: broadcast.Options{Publisher: testkit.NewFanout()}, SSE: &sse.Options{}, Lifetime: t.Context()}, {Service: broadcast.Options{Publisher: p}, Middleware: []web.Middleware{nil}}} {
		if _, err := New(bad); !errors.Is(err, broadcast.ErrInvalidOptions) {
			t.Fatal(err)
		}
	}
	for _, path := range []string{"events", "//events", "/events?x=1", "/events#x", "/events/{channel}", "/events/*", "/events/../all", "/events\n"} {
		if _, err := New(Options{Service: broadcast.Options{Publisher: p}, Path: path}); !errors.Is(err, broadcast.ErrInvalidOptions) {
			t.Fatalf("%q: %v", path, err)
		}
	}
}
