package integration

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sdk "github.com/coder/websocket"
	"github.com/go-hypercube/go-hypercube/app"
	"github.com/go-hypercube/go-hypercube/web"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/broadcastplugin"
	"github.com/go-hypercube/hypercube-broadcast/examples/authenticated/internal/exampleapp"
	ws "github.com/go-hypercube/hypercube-broadcast/websocket"
)

func websocketLifecycleOptions() ws.Options {
	o := ws.DefaultOptions()
	o.Authenticate = func(context.Context, *http.Request) (ws.Identity, error) { return ws.Identity{Subject: "trusted"}, nil }
	o.Authorize = func(context.Context, ws.Identity, string) error { return nil }
	o.CloseTimeout = 20 * time.Millisecond
	return o
}

func TestWebSocketCoreRunLifetimeShutdown(t *testing.T) {
	host := framework(t)
	fanout, err := exampleapp.Memory("run-lifetime")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fanout.Close(context.Background()) }()
	life, cancel := context.WithCancel(t.Context())
	defer cancel()
	streamFinished := make(chan struct{})
	cleaned := make(chan struct{})
	o := websocketLifecycleOptions()
	ready := make(chan struct{}, 1)
	o.OnHealth = func(_ context.Context, h ws.Health) {
		if h.State == ws.HealthConnected {
			select {
			case ready <- struct{}{}:
			default:
			}
		}
	}
	p, err := broadcastplugin.New(broadcastplugin.Options{Service: broadcast.Options{Publisher: fanout}, WebSocket: &o, Lifetime: life, WebSocketMiddleware: []web.Middleware{func(next web.Handler) web.Handler {
		return func(c *web.Context) error { defer close(streamFinished); return next(c) }
	}}})
	if err != nil {
		t.Fatal(err)
	}
	observer := shutdownObserver{afterBroadcast: true, shutdown: func() {
		select {
		case <-streamFinished:
		default:
			t.Error("plugin cleanup preceded WebSocket handler drain")
		}
		close(cleaned)
	}}
	if err = host.UsePlugin(p, observer); err != nil {
		t.Fatal(err)
	}
	address := availableAddress(t)
	server := web.New(host, web.WithAddress(address), web.WithDevelopment(true))
	server.API("", func(r *web.Router) { r.Get("/ready", func(c *web.Context) error { return c.Text(204, "") }) })
	done := make(chan error, 1)
	go func() { done <- server.Run(life) }()
	waitHTTP(t, address, "/ready")
	wait(t, ready)
	ctx, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	socket, _, err := sdk.Dial(ctx, "ws://"+address+"/broadcast/ws?channel=orders.42", &sdk.DialOptions{Subprotocols: []string{"hypercube.broadcast.v1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = socket.CloseNow() }()
	if _, _, err = socket.Read(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err = wait(t, done); err != nil {
		t.Fatal(err)
	}
	wait(t, cleaned)
}

func TestPluginSharedPublisherBinding(t *testing.T) {
	host := framework(t)
	f, err := exampleapp.Memory("ws-bindings")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close(context.Background()) }()
	life, cancel := context.WithCancel(t.Context())
	defer cancel()
	so, wo := lifecycleOptions(), websocketLifecycleOptions()
	p, err := broadcastplugin.New(broadcastplugin.Options{Service: broadcast.Options{Publisher: f}, SSE: &so, WebSocket: &wo, Lifetime: life})
	if err != nil {
		t.Fatal(err)
	}
	if err = host.UsePlugin(p); err != nil {
		t.Fatal(err)
	}
	if err = host.Setup(t.Context()); err != nil {
		t.Fatal(err)
	}
	if app.Resolve[broadcast.Publisher](host) != app.Resolve[*broadcast.Service](host) {
		t.Fatal("publisher duplicated")
	}
	if app.Resolve[*ws.Gateway](host) == nil {
		t.Fatal("WebSocket binding absent")
	}
	if err = p.Shutdown(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
}

func TestHijackedSocketsJoinedBeforePluginCleanup(t *testing.T) {
	host := framework(t)
	f, err := exampleapp.Memory("ws-caller")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close(context.Background()) }()
	life, cancel := context.WithCancel(t.Context())
	defer cancel()
	finished := make(chan struct{})
	ready := make(chan struct{}, 1)
	o := websocketLifecycleOptions()
	o.OnHealth = func(_ context.Context, h ws.Health) {
		if h.State == ws.HealthConnected {
			select {
			case ready <- struct{}{}:
			default:
			}
		}
	}
	p, err := broadcastplugin.New(broadcastplugin.Options{Service: broadcast.Options{Publisher: f}, WebSocket: &o, Lifetime: life, WebSocketMiddleware: []web.Middleware{func(next web.Handler) web.Handler {
		return func(c *web.Context) error { defer close(finished); return next(c) }
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if err = host.UsePlugin(p); err != nil {
		t.Fatal(err)
	}
	handler, err := web.New(host, web.WithDevelopment(true)).Handler(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	<-ready
	s := httptest.NewServer(handler)
	defer s.Close()
	ctx, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	socket, _, err := sdk.Dial(ctx, "ws"+strings.TrimPrefix(s.URL, "http")+"/broadcast/ws", &sdk.DialOptions{Subprotocols: []string{"hypercube.broadcast.v1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = socket.CloseNow() }()
	if _, _, err = socket.Read(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err = p.Shutdown(ctx, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-finished:
	default:
		t.Fatal("hijacked handler not joined")
	}
	if err = s.Config.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err = host.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestPluginDistinctTransportRoutesAndMiddleware(t *testing.T) {
	host := framework(t)
	f, err := exampleapp.Memory("ws-routes")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close(context.Background()) }()
	life, cancel := context.WithCancel(t.Context())
	defer cancel()
	so, wo := lifecycleOptions(), websocketLifecycleOptions()
	ready := make(chan struct{}, 2)
	health := func(_ context.Context, h ws.Health) {
		if h.State == ws.HealthConnected {
			ready <- struct{}{}
		}
	}
	so.OnHealth = health
	wo.OnHealth = health
	middleware := func(value string) web.Middleware {
		return func(next web.Handler) web.Handler {
			return func(c *web.Context) error { c.Response.Header().Set("X-Transport", value); return next(c) }
		}
	}
	p, err := broadcastplugin.New(broadcastplugin.Options{Service: broadcast.Options{Publisher: f}, SSE: &so, WebSocket: &wo, Lifetime: life, Path: "/custom/events", WebSocketPath: "/custom/ws", Middleware: []web.Middleware{middleware("sse")}, WebSocketMiddleware: []web.Middleware{middleware("ws")}})
	if err != nil {
		t.Fatal(err)
	}
	if err = host.UsePlugin(p); err != nil {
		t.Fatal(err)
	}
	handler, err := web.New(host, web.WithDevelopment(true)).Handler(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	<-ready
	<-ready
	for _, tc := range []struct{ path, transport string }{{"/custom/events?channel=orders.42", "sse"}, {"/custom/ws", "ws"}} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("HEAD", tc.path, nil))
		if w.Code != 204 || w.Header().Get("X-Transport") != tc.transport {
			t.Fatal(w.Code, w.Header())
		}
	}
	if err = p.Shutdown(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
}

func TestWebSocketUncooperativeHandlerPreservesCoreResources(t *testing.T) {
	host := framework(t)
	f, err := exampleapp.Memory("ws-uncooperative")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close(context.Background()) }()
	life, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var cleaned atomic.Bool
	o := websocketLifecycleOptions()
	ready := make(chan struct{}, 1)
	o.OnHealth = func(_ context.Context, h ws.Health) {
		if h.State == ws.HealthConnected {
			select {
			case ready <- struct{}{}:
			default:
			}
		}
	}
	o.AuthorizeMessage = func(context.Context, ws.Identity, ws.Request) error { return nil }
	o.Handler = ws.MessageHandlerFunc(func(context.Context, ws.Identity, ws.Request) (json.RawMessage, error) {
		close(entered)
		<-release
		defer close(finished)
		return []byte(`null`), nil
	})
	p, err := broadcastplugin.New(broadcastplugin.Options{Service: broadcast.Options{Publisher: f}, WebSocket: &o, Lifetime: life})
	if err != nil {
		t.Fatal(err)
	}
	if err = host.UsePlugin(p, shutdownObserver{shutdown: func() { cleaned.Store(true) }}); err != nil {
		t.Fatal(err)
	}
	address := availableAddress(t)
	options := web.DefaultOptions()
	options.Address = address
	options.Development = true
	options.ShutdownTimeout = 20 * time.Millisecond
	server := web.New(host, web.WithOptions(options))
	server.API("", func(r *web.Router) { r.Get("/ready", func(c *web.Context) error { return c.Text(204, "") }) })
	done := make(chan error, 1)
	go func() { done <- server.Run(life) }()
	waitHTTP(t, address, "/ready")
	<-ready
	ctx, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	socket, _, err := sdk.Dial(ctx, "ws://"+address+"/broadcast/ws", &sdk.DialOptions{Subprotocols: []string{"hypercube.broadcast.v1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = socket.CloseNow() }()
	if _, _, err = socket.Read(ctx); err != nil {
		t.Fatal(err)
	}
	if err = socket.Write(ctx, sdk.MessageText, []byte(`{"type":"request","id":"1","action":"a","data":null}`)); err != nil {
		t.Fatal(err)
	}
	<-entered
	cancel()
	runErr := wait(t, done)
	if !errors.Is(runErr, web.ErrHandlersRunning) || cleaned.Load() {
		close(release)
		t.Fatal("live callback resources released", runErr, cleaned.Load())
	}
	close(release)
	<-finished
	if err = p.Shutdown(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	if err = host.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !cleaned.Load() {
		t.Fatal("deferred cleanup did not finish")
	}
}
