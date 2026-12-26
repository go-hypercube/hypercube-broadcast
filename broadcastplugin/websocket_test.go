package broadcastplugin

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
	ws "github.com/go-hypercube/hypercube-broadcast/websocket"
)

func wsPolicies() ws.Options {
	return ws.Options{Authenticate: func(context.Context, *http.Request) (ws.Identity, error) { return ws.Identity{Subject: "user"}, nil }, Authorize: func(context.Context, ws.Identity, string) error { return nil }, CloseTimeout: 20 * time.Millisecond}
}

func TestPluginSSEOnlyWebSocketOnlyBoth(t *testing.T) {
	for _, mode := range []string{"sse", "ws", "both"} {
		f := testkit.NewFanout()
		so, wo := policies(), wsPolicies()
		o := Options{Service: broadcast.Options{Publisher: f}, Lifetime: t.Context()}
		if mode != "ws" {
			o.SSE = &so
		}
		if mode != "sse" {
			o.WebSocket = &wo
		}
		p, err := New(o)
		if err != nil {
			t.Fatal(mode, err)
		}
		if (p.gateway != nil) != (mode != "ws") || (p.socket != nil) != (mode != "sse") {
			t.Fatal("transport accidentally required another", mode)
		}
		if err = p.Shutdown(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		if f.Closed.Load() != 0 {
			t.Fatal("borrowed fanout closed")
		}
	}
}

func TestPluginTransportPathsAndMiddleware(t *testing.T) {
	so, wo := policies(), wsPolicies()
	for _, bad := range []Options{{Service: broadcast.Options{Publisher: testkit.NewFanout()}, WebSocket: &wo}, {Service: broadcast.Options{Publisher: testkit.NewFanout()}, SSE: &so, WebSocket: &wo, Lifetime: t.Context(), Path: "/same", WebSocketPath: "/same"}, {Service: broadcast.Options{Publisher: testkit.NewFanout()}, WebSocket: &wo, Lifetime: t.Context(), WebSocketPath: "bad"}} {
		if _, err := New(bad); !errors.Is(err, broadcast.ErrInvalidOptions) {
			t.Fatal(err)
		}
	}
}

func TestPluginSecondGatewayStartupFailure(t *testing.T) {
	so, wo := policies(), wsPolicies()
	p, err := New(Options{Service: broadcast.Options{Publisher: testkit.NewFanout()}, SSE: &so, WebSocket: &wo, Lifetime: t.Context()})
	if err != nil {
		t.Fatal(err)
	}
	p.registered = true
	if err = p.socket.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err = p.Boot(t.Context(), nil); err == nil {
		t.Fatal("failed second gateway accepted")
	}
	if p.gateway.Health().State != ws.HealthClosed {
		t.Fatal("first gateway retained after second startup failed")
	}
	if err = p.Shutdown(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
}

func TestPluginClosesBothUnderOneBudget(t *testing.T) {
	so, wo := policies(), wsPolicies()
	entered, release := make(chan struct{}), make(chan struct{})
	so.OnHealth = func(context.Context, ws.Health) { close(entered); <-release }
	p, err := New(Options{Service: broadcast.Options{Publisher: testkit.NewFanout()}, SSE: &so, WebSocket: &wo, Lifetime: t.Context()})
	if err != nil {
		t.Fatal(err)
	}
	p.registered = true
	if err = p.Boot(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	<-entered
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	err = p.Shutdown(ctx, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		close(release)
		t.Fatal(err)
	}
	if p.socket.Health().State != ws.HealthClosed {
		close(release)
		t.Fatal("second gateway was never canceled")
	}
	close(release)
	if err = p.Shutdown(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
}
