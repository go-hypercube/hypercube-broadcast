package integration

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/app"
	"github.com/go-hypercube/go-hypercube/plugin"
	"github.com/go-hypercube/go-hypercube/web"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/broadcastplugin"
	"github.com/go-hypercube/hypercube-broadcast/examples/authenticated/internal/exampleapp"
	"github.com/go-hypercube/hypercube-broadcast/sse"
	memoryqueue "github.com/go-hypercube/hypercube-queue-memory"
)

func framework(t *testing.T) *app.App {
	t.Helper()
	a := authApp(t)
	host, err := app.New(&app.Options{Config: settings{}, Database: a.DB, DatabaseDialect: "sqlite", Cache: a.Cache, Queue: memoryqueue.New(), Sessions: a.Sessions, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := host.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	return host
}

func TestPluginServiceBindingsIdentical(t *testing.T) {
	host := framework(t)
	var calls atomic.Int32
	publisher := broadcast.PublisherFunc(func(context.Context, broadcast.Event) error { calls.Add(1); return nil })
	p, err := broadcastplugin.New(broadcastplugin.Options{Service: broadcast.Options{Publisher: publisher}})
	if err != nil {
		t.Fatal(err)
	}
	if p.Name() != "broadcast" || p.Version() != "v0.1.0" || len(p.Dependencies()) != 0 {
		t.Fatal("plugin metadata")
	}
	if err = host.UsePlugin(p); err != nil {
		t.Fatal(err)
	}
	if err = host.Setup(t.Context()); err != nil {
		t.Fatal(err)
	}
	service := app.Resolve[*broadcast.Service](host)
	bound := app.Resolve[broadcast.Publisher](host)
	if bound != service {
		t.Fatal("Publisher bypasses validating Service")
	}
	if err = bound.Publish(t.Context(), broadcast.Event{}); !errors.Is(err, broadcast.ErrInvalidEvent) || calls.Load() != 0 {
		t.Fatalf("validation bypass: %v", err)
	}
	if _, ok := app.TryResolve[*sse.Gateway](host); ok {
		t.Fatal("service-only plugin created gateway")
	}
}

func TestPluginStatelessGetAndHead(t *testing.T) {
	host := framework(t)
	f, err := exampleapp.Memory("plugin")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close(context.Background()) }()
	life, stop := context.WithCancel(t.Context())
	defer stop()
	ready := make(chan struct{}, 1)
	o := sse.DefaultOptions()
	o.Authenticate = func(context.Context, *http.Request) (sse.Identity, error) {
		return sse.Identity{Subject: "trusted"}, nil
	}
	o.Authorize = func(context.Context, sse.Identity, string) error { return nil }
	o.OnHealth = func(_ context.Context, h sse.Health) {
		if h.State == sse.HealthConnected {
			ready <- struct{}{}
		}
	}
	p, err := broadcastplugin.New(broadcastplugin.Options{Service: broadcast.Options{Publisher: f}, SSE: &o, Lifetime: life, Path: "/custom/events"})
	if err != nil {
		t.Fatal(err)
	}
	o.Authenticate = nil // constructor owns a validated snapshot.
	if err = host.UsePlugin(p); err != nil {
		t.Fatal(err)
	}
	handler, err := web.New(host, web.WithDevelopment(true)).Handler(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	wait(t, ready)
	probe := httptest.NewRecorder()
	handler.ServeHTTP(probe, httptest.NewRequest("HEAD", "/custom/events?channel=orders.42", nil))
	if probe.Code != 204 || probe.Body.Len() != 0 || len(probe.Result().Cookies()) != 0 {
		t.Fatalf("%d %q", probe.Code, probe.Body.String())
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w := newProbeWriter()
	done := make(chan struct{})
	go func() {
		defer close(done)
		handler.ServeHTTP(w, httptest.NewRequest("GET", "/custom/events?channel=orders.42", nil).WithContext(ctx))
	}()
	defer func() { cancel(); wait(t, done) }()
	wait(t, w.frames)
	stop()
	wait(t, done)
	if len(w.header.Values("Set-Cookie")) != 0 {
		t.Fatal("plugin route created anonymous browser session")
	}
}

func TestPluginBootContextNotLifetime(t *testing.T) {
	host := framework(t)
	f, err := exampleapp.Memory("boot")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close(context.Background()) }()
	life, stop := context.WithCancel(t.Context())
	defer stop()
	ready := make(chan struct{}, 1)
	o := sse.DefaultOptions()
	o.Authenticate = func(context.Context, *http.Request) (sse.Identity, error) {
		return sse.Identity{Subject: "trusted"}, nil
	}
	o.Authorize = func(context.Context, sse.Identity, string) error { return nil }
	o.OnHealth = func(_ context.Context, h sse.Health) {
		if h.State == sse.HealthConnected {
			ready <- struct{}{}
		}
	}
	p, err := broadcastplugin.New(broadcastplugin.Options{Service: broadcast.Options{Publisher: f}, SSE: &o, Lifetime: life})
	if err != nil {
		t.Fatal(err)
	}
	if err = host.UsePlugin(p); err != nil {
		t.Fatal(err)
	}
	if err = host.Setup(t.Context()); err != nil {
		t.Fatal(err)
	}
	boot, cancel := context.WithCancel(t.Context())
	if err = host.Boot(boot); err != nil {
		t.Fatal(err)
	}
	wait(t, ready)
	cancel()
	g := app.Resolve[*sse.Gateway](host)
	w := httptest.NewRecorder()
	g.ServeHTTP(w, httptest.NewRequest("HEAD", "/events?channel=orders.42", nil))
	if w.Code != 204 {
		t.Fatalf("Boot context owns lifetime: %d", w.Code)
	}
	if err = host.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err = f.Publish(t.Context(), broadcast.Event{Channel: "orders.42", Name: "changed", ID: "after-plugin", Time: time.Now().UTC(), Data: []byte(`{}`)}); err != nil {
		t.Fatalf("plugin closed injected fanout: %v", err)
	}
}

type failingPlugin struct{}

func (failingPlugin) Name() string    { return "failure" }
func (failingPlugin) Version() string { return "v0.1.0" }
func (failingPlugin) Dependencies() []plugin.DependencyDesc {
	return []plugin.DependencyDesc{{ID: "broadcast"}}
}

func (failingPlugin) Register(context.Context, *plugin.App) (*plugin.Registration, error) {
	return nil, errors.New("expected startup failure")
}
func (failingPlugin) Boot(context.Context, *plugin.App) error { return nil }
func TestPluginPartialStartupShutdown(t *testing.T) {
	host := framework(t)
	f, err := exampleapp.Memory("partial")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close(context.Background()) }()
	o := sse.DefaultOptions()
	o.Authenticate = func(context.Context, *http.Request) (sse.Identity, error) {
		return sse.Identity{Subject: "trusted"}, nil
	}
	o.Authorize = func(context.Context, sse.Identity, string) error { return nil }
	p, err := broadcastplugin.New(broadcastplugin.Options{Service: broadcast.Options{Publisher: f}, SSE: &o, Lifetime: t.Context()})
	if err != nil {
		t.Fatal(err)
	}
	if err = host.UsePlugin(p, failingPlugin{}); err != nil {
		t.Fatal(err)
	}
	if err = host.Setup(t.Context()); err == nil {
		t.Fatal("startup unexpectedly succeeded")
	}
	if g := app.Resolve[*sse.Gateway](host); g.Health().State != sse.HealthClosed {
		t.Fatal(g.Health())
	}
	if err = p.Shutdown(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
}

func TestPluginPreservesBrowserFallback(t *testing.T) {
	host := framework(t)
	f, err := exampleapp.Memory("browser-fallback")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close(context.Background()) }()
	o := lifecycleOptions()
	p, err := broadcastplugin.New(broadcastplugin.Options{Service: broadcast.Options{Publisher: f}, SSE: &o, Lifetime: t.Context()})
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
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest("GET", "/unrelated-missing", nil))
	if strings.Contains(response.Header().Get("Content-Type"), "application/json") {
		t.Fatal("SSE plugin changed unrelated browser fallback to JSON")
	}
}

type bootFailurePlugin struct{}

func (bootFailurePlugin) Name() string    { return "boot-failure" }
func (bootFailurePlugin) Version() string { return "v0.1.0" }
func (bootFailurePlugin) Dependencies() []plugin.DependencyDesc {
	return []plugin.DependencyDesc{{ID: "broadcast"}}
}

func (bootFailurePlugin) Register(context.Context, *plugin.App) (*plugin.Registration, error) {
	return &plugin.Registration{}, nil
}

func (bootFailurePlugin) Boot(context.Context, *plugin.App) error {
	return errors.New("expected later boot failure")
}

func TestPluginLaterBootFailureJoinsGateway(t *testing.T) {
	host := framework(t)
	fanout, err := exampleapp.Memory("boot-failure")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fanout.Close(context.Background()) }()
	options := lifecycleOptions()
	p, err := broadcastplugin.New(broadcastplugin.Options{Service: broadcast.Options{Publisher: fanout}, SSE: &options, Lifetime: t.Context()})
	if err != nil {
		t.Fatal(err)
	}
	if err = host.UsePlugin(p, bootFailurePlugin{}); err != nil {
		t.Fatal(err)
	}
	_, err = web.New(host, web.WithDevelopment(true)).Handler(t.Context())
	if err == nil {
		t.Fatal("later Boot succeeded")
	}
	gateway := app.Resolve[*sse.Gateway](host)
	if err = gateway.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if gateway.Health().State != sse.HealthClosed {
		t.Fatal("gateway remained live after Boot failure")
	}
}
