package websocket

import (
	"context"
	"sync"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/gateway"
)

// Gateway owns the shared engine and admitted HTTP handlers. The injected
// Fanout remains application-owned and must outlive a successful Close.
type Gateway struct {
	options    Options
	engine     *gateway.Engine
	mu         sync.Mutex
	closed     bool
	handlers   sync.WaitGroup
	joined     chan struct{}
	life       context.Context
	cancel     context.CancelFunc
	parentStop func() bool
	parentDone chan struct{}
}

// New validates all collaborators and data settings without I/O or workers.
func New(f broadcast.Fanout, o Options) (*Gateway, error) {
	o, err := normalize(o)
	if err != nil {
		return nil, err
	}
	e, err := gateway.New(f, o.common())
	if err != nil {
		return nil, err
	}
	life, cancel := context.WithCancel(context.Background())
	return &Gateway{options: o, engine: e, joined: make(chan struct{}), life: life, cancel: cancel}, nil
}

// Start starts one nonblocking backend supervisor under the supplied lifetime.
func (g *Gateway) Start(ctx context.Context) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return broadcast.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := g.engine.Start(g.life); err != nil {
		return err
	}
	g.parentDone = make(chan struct{})
	g.parentStop = context.AfterFunc(ctx, func() { defer close(g.parentDone); g.cancel() })
	return nil
}

// Health returns the current backend state without a delivery guarantee.
func (g *Gateway) Health() Health { return g.engine.Health() }
