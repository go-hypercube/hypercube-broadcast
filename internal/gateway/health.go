package gateway

import (
	"context"

	"github.com/go-hypercube/hypercube-broadcast/stream"
)

// Health is immediately readable while optional observers are slow.
func (e *Engine) Health() stream.Health { e.mu.Lock(); defer e.mu.Unlock(); return e.health }

// healthLocked queues one coalesced snapshot without invoking application code.
func (e *Engine) healthLocked(h stream.Health) {
	if e.closed && h.State != stream.HealthClosed {
		return
	}
	e.health = h
	select {
	case <-e.notifications:
	default:
	}
	select {
	case e.notifications <- h:
	default:
	}
}

func (e *Engine) healthWorker() {
	defer e.background.Done()
	notify := func(h stream.Health) {
		if e.options.OnHealth == nil {
			return
		}
		ctx, cancel := context.WithTimeout(e.life, e.options.CallbackTimeout)
		defer cancel()
		defer func() { _ = recover() }()
		e.options.OnHealth(ctx, h)
	}
	for {
		select {
		case h := <-e.notifications:
			notify(h)
		case <-e.life.Done():
			select {
			case h := <-e.notifications:
				notify(h)
			default:
			}
			return
		}
	}
}
