package integration

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/plugin"
	"github.com/go-hypercube/go-hypercube/web"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/broadcastplugin"
	"github.com/go-hypercube/hypercube-broadcast/examples/authenticated/internal/exampleapp"
	"github.com/go-hypercube/hypercube-broadcast/sse"
)

type shutdownObserver struct {
	afterBroadcast bool
	shutdown       func()
}

func (shutdownObserver) Name() string    { return "cleanup-observer" }
func (shutdownObserver) Version() string { return "v0.1.0" }
func (p shutdownObserver) Dependencies() []plugin.DependencyDesc {
	if p.afterBroadcast {
		return []plugin.DependencyDesc{{ID: "broadcast"}}
	}
	return nil
}

func (shutdownObserver) Register(context.Context, *plugin.App) (*plugin.Registration, error) {
	return &plugin.Registration{}, nil
}
func (shutdownObserver) Boot(context.Context, *plugin.App) error       { return nil }
func (p shutdownObserver) Shutdown(context.Context, *plugin.App) error { p.shutdown(); return nil }
func lifecycleOptions() sse.Options {
	o := sse.DefaultOptions()
	o.Authenticate = func(context.Context, *http.Request) (sse.Identity, error) {
		return sse.Identity{Subject: "lifecycle"}, nil
	}
	o.Authorize = func(context.Context, sse.Identity, string) error { return nil }
	return o
}

func availableAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err = listener.Close(); err != nil {
		t.Fatal(err)
	}
	return address
}

func waitHTTP(t *testing.T, address, path string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client := &http.Client{Timeout: time.Second}
	for {
		request, err := http.NewRequestWithContext(ctx, "GET", "http://"+address+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := client.Do(request)
		if err == nil {
			_ = response.Body.Close()
			if response.StatusCode == 204 {
				return
			}
		}
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			t.Fatal("server readiness failed")
		}
	}
}

func TestCoreRunLifetimeStopsSSEBeforePluginCleanup(t *testing.T) {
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
	o := lifecycleOptions()
	ready := make(chan struct{}, 1)
	o.OnHealth = func(_ context.Context, h sse.Health) {
		if h.State == sse.HealthConnected {
			select {
			case ready <- struct{}{}:
			default:
			}
		}
	}
	p, err := broadcastplugin.New(broadcastplugin.Options{Service: broadcast.Options{Publisher: fanout}, SSE: &o, Lifetime: life, Middleware: []web.Middleware{func(next web.Handler) web.Handler {
		return func(c *web.Context) error { defer close(streamFinished); return next(c) }
	}}})
	if err != nil {
		t.Fatal(err)
	}
	observer := shutdownObserver{afterBroadcast: true, shutdown: func() {
		select {
		case <-streamFinished:
		default:
			t.Error("plugin cleanup preceded SSE handler drain")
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
	request, err := http.NewRequestWithContext(t.Context(), "GET", "http://"+address+"/broadcast/events?channel=orders.42", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := (&http.Client{Timeout: 3 * time.Second}).Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != 200 {
		t.Fatal(response.StatusCode)
	}
	cancel()
	if err = wait(t, done); err != nil {
		t.Fatal(err)
	}
	wait(t, cleaned)
}

func TestCallerOwnedServerShutdown(t *testing.T) {
	host := framework(t)
	fanout, err := exampleapp.Memory("caller-owned")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fanout.Close(context.Background()) }()
	life, cancel := context.WithCancel(t.Context())
	defer cancel()
	o := lifecycleOptions()
	ready := make(chan struct{}, 1)
	o.OnHealth = func(_ context.Context, h sse.Health) {
		if h.State == sse.HealthConnected {
			select {
			case ready <- struct{}{}:
			default:
			}
		}
	}
	p, err := broadcastplugin.New(broadcastplugin.Options{Service: broadcast.Options{Publisher: fanout}, SSE: &o, Lifetime: life})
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
	wait(t, ready)
	server := httptest.NewServer(handler)
	defer server.Close()
	request, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/broadcast/events?channel=orders.42", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != 200 {
		t.Fatal(response.StatusCode)
	}
	cancel()
	ctx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	if err = server.Config.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err = host.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestUncooperativeHandlerDefersResourceRelease(t *testing.T) {
	host := framework(t)
	entered, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var cleaned atomic.Bool
	observer := shutdownObserver{shutdown: func() { cleaned.Store(true) }}
	if err := host.UsePlugin(observer); err != nil {
		t.Fatal(err)
	}
	life, cancel := context.WithCancel(t.Context())
	defer cancel()
	address := availableAddress(t)
	options := web.DefaultOptions()
	options.Address = address
	options.Development = true
	options.ShutdownTimeout = 20 * time.Millisecond
	server := web.New(host, web.WithOptions(options))
	server.API("", func(r *web.Router) {
		r.Get("/ready", func(c *web.Context) error { return c.Text(204, "") })
		r.Get("/hold", func(*web.Context) error { defer close(finished); close(entered); <-release; return nil })
	})
	done := make(chan error, 1)
	go func() { done <- server.Run(life) }()
	waitHTTP(t, address, "/ready")
	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone)
		response, err := (&http.Client{Timeout: time.Second}).Get("http://" + address + "/hold")
		if err == nil {
			_ = response.Body.Close()
		}
	}()
	wait(t, entered)
	cancel()
	err := wait(t, done)
	if !errors.Is(err, web.ErrHandlersRunning) || cleaned.Load() {
		t.Errorf("live-handler resources released: err=%v cleaned=%v", err, cleaned.Load())
	}
	close(release)
	wait(t, finished)
	wait(t, clientDone)
	if err = host.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !cleaned.Load() {
		t.Fatal("deferred cleanup did not run after join")
	}
}

func TestPluginDoesNotCloseInjectedFanout(t *testing.T) {
	fanout, err := exampleapp.Memory("borrowed")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fanout.Close(context.Background()) }()
	o := lifecycleOptions()
	p, err := broadcastplugin.New(broadcastplugin.Options{Service: broadcast.Options{Publisher: fanout}, SSE: &o, Lifetime: t.Context()})
	if err != nil {
		t.Fatal(err)
	}
	if err = p.Shutdown(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	service, err := broadcast.NewService(broadcast.Options{Publisher: fanout})
	if err != nil {
		t.Fatal(err)
	}
	if err = service.Publish(t.Context(), broadcast.Event{Channel: "orders.42", Name: "changed", Data: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
}
