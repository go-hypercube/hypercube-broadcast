package broadcastplugin

import (
	"context"
	"sync"

	"github.com/go-hypercube/go-hypercube/plugin"
	"github.com/go-hypercube/go-hypercube/web"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/sse"
)

// Plugin owns only its optional gateway; Service borrows the injected publisher.
// Construction prepares validated immutable snapshots without I/O or workers.
type Plugin struct {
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
	p := &Plugin{service: service, lifetime: o.Lifetime, path: o.Path, middleware: append([]web.Middleware(nil), o.Middleware...)}
	if o.SSE != nil {
		if nilContext(o.Lifetime) {
			return nil, broadcast.ErrInvalidOptions
		}
		fanout, ok := o.Service.Publisher.(broadcast.Fanout)
		if !ok {
			return nil, broadcast.ErrInvalidOptions
		}
		p.gateway, err = sse.New(fanout, *o.SSE)
		if err != nil {
			return nil, err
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
	plugin.Bind[*broadcast.Service](*a, p.service)
	plugin.Bind[broadcast.Publisher](*a, p.service)
	if p.gateway != nil {
		plugin.Bind[*sse.Gateway](*a, p.gateway)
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
	p.booted = true
	return nil
}

// Shutdown also cleans up a constructed/registered gateway after partial startup.
// Repeated calls can finish a prior timed-out join; fanout ownership never transfers.
func (p *Plugin) Shutdown(ctx context.Context, _ *plugin.App) error {
	p.mu.Lock()
	p.closed = true
	gateway := p.gateway
	p.mu.Unlock()
	if gateway != nil {
		return gateway.Close(ctx)
	}
	return nil
}
