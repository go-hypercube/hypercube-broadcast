package broadcastplugin

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/go-hypercube/go-hypercube/plugin"
	"github.com/go-hypercube/go-hypercube/web"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/sse"
	ws "github.com/go-hypercube/hypercube-broadcast/websocket"
)

// Plugin owns only its optional gateway; Service borrows the injected publisher.
// Construction prepares validated immutable snapshots without I/O or workers.
type Plugin struct {
	// instrumentation supplies host defaults to preconstructed service and gateways.
	instrumentation            *instrumentationRelay
	socket                     *ws.Gateway
	socketPath                 string
	socketMiddleware           []web.Middleware
	cancel                     context.CancelFunc
	shutdownTimeout            time.Duration
	service                    *broadcast.Service
	gateway                    *sse.Gateway
	lifetime                   context.Context
	path                       string
	middleware                 []web.Middleware
	mu                         sync.Mutex
	registered, booted, closed bool
}

var (
	_ plugin.Plugin     = (*Plugin)(nil)
	_ plugin.Shutdowner = (*Plugin)(nil)
	_ web.RouteProvider = (*Plugin)(nil)
)

// New validates both service and optional gateway without network I/O. Preparing
// a gateway here validates/snapshots callbacks, but creates no owned worker until Boot.
func New(o Options) (*Plugin, error) {
	relay := &instrumentationRelay{}
	if o.Service.Instrumentation == nil {
		o.Service.Instrumentation = relay
	}
	if o.SSE != nil {
		value := *o.SSE
		if value.Instrumentation == nil {
			value.Instrumentation = relay
		}
		o.SSE = &value
	}
	if o.WebSocket != nil {
		value := *o.WebSocket
		if value.Instrumentation == nil {
			value.Instrumentation = relay
		}
		o.WebSocket = &value
	}
	if o.WebSocketPath == "" {
		o.WebSocketPath = "/broadcast/ws"
	}
	if !validPath(o.WebSocketPath) {
		return nil, broadcast.ErrInvalidOptions
	}
	for _, middleware := range o.WebSocketMiddleware {
		if middleware == nil {
			return nil, broadcast.ErrInvalidOptions
		}
	}
	if o.Path == "" {
		o.Path = "/broadcast/events"
	}
	if !validPath(o.Path) {
		return nil, broadcast.ErrInvalidOptions
	}
	for _, middleware := range o.Middleware {
		if middleware == nil {
			return nil, broadcast.ErrInvalidOptions
		}
	}
	service, err := broadcast.NewService(o.Service)
	if err != nil {
		return nil, err
	}
	if o.SSE != nil && o.WebSocket != nil && o.Path == o.WebSocketPath {
		return nil, broadcast.ErrInvalidOptions
	}
	p := &Plugin{instrumentation: relay, service: service, lifetime: o.Lifetime, path: o.Path, middleware: append([]web.Middleware(nil), o.Middleware...), socketPath: o.WebSocketPath, socketMiddleware: append([]web.Middleware(nil), o.WebSocketMiddleware...), shutdownTimeout: 10 * time.Second, cancel: func() {}}
	if o.SSE != nil || o.WebSocket != nil {
		if nilContext(o.Lifetime) {
			return nil, broadcast.ErrInvalidOptions
		}
		p.lifetime, p.cancel = context.WithCancel(o.Lifetime)
	}
	if o.SSE != nil {
		if nilContext(o.Lifetime) {
			return nil, broadcast.ErrInvalidOptions
		}
		fanout, ok := o.Service.Publisher.(broadcast.Fanout)
		if !ok {
			p.cancel()
			return nil, broadcast.ErrInvalidOptions
		}
		p.gateway, err = sse.New(fanout, *o.SSE)
		if err != nil {
			p.cancel()
			return nil, err
		}
	}
	if o.WebSocket != nil {
		fanout, ok := o.Service.Publisher.(broadcast.Fanout)
		if !ok {
			p.cancel()
			return nil, broadcast.ErrInvalidOptions
		}
		p.socket, err = ws.New(fanout, *o.WebSocket)
		if err != nil {
			p.cancel()
			return nil, err
		}
	}

	// One total shutdown budget derived from enabled adapters' normalized values.
	if o.SSE != nil {
		p.shutdownTimeout = o.SSE.ShutdownTimeout
		if p.shutdownTimeout == 0 {
			p.shutdownTimeout = 10 * time.Second
		}
	}
	if o.WebSocket != nil {
		duration := o.WebSocket.ShutdownTimeout
		if duration == 0 {
			duration = 10 * time.Second
		}
		if o.SSE == nil {
			p.shutdownTimeout = duration
		} else {
			p.shutdownTimeout = max(p.shutdownTimeout, duration)
		}
	}
	return p, nil
}

// Name is the plugin namespace.
func (*Plugin) Name() string { return "broadcast" }

// Version identifies this optional integration's API.
func (*Plugin) Version() string { return "v0.1.0" }

// Dependencies is empty: application identity policy is explicitly injected.
func (*Plugin) Dependencies() []plugin.DependencyDesc { return nil }

// Register binds the identical validating instance under both public types.
func (p *Plugin) Register(ctx context.Context, a *plugin.App) (*plugin.Registration, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if a == nil {
		return nil, broadcast.ErrInvalidOptions
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, broadcast.ErrClosed
	}
	if p.registered {
		return nil, sse.ErrStarted
	}
	p.instrumentation.bind(a.Instrumentation())
	plugin.Bind[*broadcast.Service](*a, p.service)
	plugin.Bind[broadcast.Publisher](*a, p.service)
	if p.gateway != nil {
		plugin.Bind[*sse.Gateway](*a, p.gateway)
	}
	if p.socket != nil {
		plugin.Bind[*ws.Gateway](*a, p.socket)
	}
	p.registered = true
	return &plugin.Registration{}, nil
}

// Boot checks its callback context but uses only the explicit application lifetime.
func (p *Plugin) Boot(ctx context.Context, _ *plugin.App) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return broadcast.ErrClosed
	}
	if !p.registered {
		return broadcast.ErrInvalidOptions
	}
	if p.booted {
		return nil
	}
	if p.gateway != nil {
		if err := p.gateway.Start(p.lifetime); err != nil {
			return err
		}
	}
	if p.socket != nil {
		if err := p.socket.Start(p.lifetime); err != nil {
			p.cancel()
			cleanup, cancel := context.WithTimeout(context.Background(), p.shutdownTimeout)
			defer cancel()
			return errors.Join(err, p.closeGateways(cleanup))
		}
	}
	p.booted = true
	return nil
}

// Shutdown also cleans up a constructed/registered gateway after partial startup.
// Repeated calls can finish a prior timed-out join; fanout ownership never transfers.
func (p *Plugin) Shutdown(parent context.Context, _ *plugin.App) error {
	p.mu.Lock()
	p.closed = true
	p.cancel()
	p.mu.Unlock()
	ctx, cancel := context.WithTimeout(parent, p.shutdownTimeout)
	defer cancel()
	return p.closeGateways(ctx)
}

// Close calls are concurrent but owned: both cancellation paths run before the
// shared budget is spent, and this function joins both bounded calls.
func (p *Plugin) closeGateways(ctx context.Context) error {
	results := make(chan error, 2)
	count := 0
	if p.gateway != nil {
		count++
		go func() { results <- p.gateway.Close(ctx) }()
	}
	if p.socket != nil {
		count++
		go func() { results <- p.socket.Close(ctx) }()
	}
	var result error
	for range count {
		result = errors.Join(result, <-results)
	}
	return result
}
