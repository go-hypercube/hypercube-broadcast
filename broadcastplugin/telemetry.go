package broadcastplugin

import (
	"context"
	"sync"

	"github.com/go-hypercube/go-hypercube/observe"
)

// instrumentationRelay binds the host observer once during registration.
// Preconstructed services and gateways borrow it without owning any resources.
type instrumentationRelay struct {
	// mu protects the observer during registration and concurrent accidental use.
	mu sync.RWMutex
	// observer is the caller-owned application observer.
	observer observe.Instrumentation
}

// bind associates the host observer before plugin services are exposed.
func (r *instrumentationRelay) bind(i observe.Instrumentation) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.observer = i
}

// get reads the current observer without retaining a lock across callbacks.
func (r *instrumentationRelay) get() observe.Instrumentation {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.observer
}

// Start delegates operation creation to the host observer.
func (r *instrumentationRelay) Start(ctx context.Context, op observe.Operation) (context.Context, observe.Scope) {
	if observer := r.get(); observer != nil {
		return observer.Start(ctx, op)
	}
	return ctx, nil
}

// Inject delegates bounded propagation to the host observer.
func (r *instrumentationRelay) Inject(ctx context.Context, carrier map[string]string) {
	if observer := r.get(); observer != nil {
		observer.Inject(ctx, carrier)
	}
}

// Extract delegates incoming propagation to the host observer.
func (r *instrumentationRelay) Extract(ctx context.Context, carrier map[string]string) context.Context {
	if observer := r.get(); observer != nil {
		return observer.Extract(ctx, carrier)
	}
	return ctx
}
