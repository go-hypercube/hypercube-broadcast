package websocket

import (
	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/gateway"
)

// Gateway borrows its Fanout and application callbacks. Connection lifecycle
// methods are implemented by the transport ownership layer.
type Gateway struct {
	options Options
	engine  *gateway.Engine
}

// New validates collaborators and bounds without I/O, workers or ownership transfer.
func New(f broadcast.Fanout, o Options) (*Gateway, error) {
	o, err := normalize(o)
	if err != nil {
		return nil, err
	}
	engine, err := gateway.New(f, o.common())
	if err != nil {
		return nil, err
	}
	return &Gateway{options: o, engine: engine}, nil
}
