package broadcastplugin

import (
	"path"

	"github.com/go-hypercube/go-hypercube/web"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// RegisterRoutes uses a stateless scope. Existing GET matching also handles HEAD;
// the SSE adapter performs its finite probe without installing browser sessions.
func (p *Plugin) RegisterRoutes(router *web.Router) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return broadcast.ErrClosed
	}
	if p.gateway == nil && p.socket == nil {
		return nil
	}
	if !p.registered || router == nil {
		return broadcast.ErrInvalidOptions
	}
	if p.gateway != nil {
		router.API(path.Dir(p.path), func(r *web.Router) { r.Middleware(p.middleware...); r.Get(path.Base(p.path), web.FromHTTP(p.gateway)) })
	}
	if p.socket != nil {
		router.API(path.Dir(p.socketPath), func(r *web.Router) {
			r.Middleware(p.socketMiddleware...)
			r.Get(path.Base(p.socketPath), web.FromHTTP(p.socket))
		})
	}
	return nil
}
