package gateway

import (
	"context"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/stream"
)

// joinSubscription keeps ownership after individual bounded Close attempts.
func (e *Engine) joinSubscription(s broadcast.Subscription) {
	for {
		ctx, cancel := context.WithTimeout(context.Background(), e.options.ShutdownTimeout)
		err := s.Close(ctx)
		cancel()
		if err == nil {
			return
		}
		timer := time.NewTimer(10 * time.Millisecond)
		<-timer.C
	}
}

func (e *Engine) stop() {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	e.closed = true
	clients := e.endClientsLocked(broadcast.ErrClosed, "closed")
	e.healthLocked(stream.Health{State: stream.HealthClosed})
	e.mu.Unlock()
	e.cancel()
	for _, c := range clients {
		c.cancel()
	}
	go func() {
		e.ops.Wait()
		e.background.Wait()
		if e.parentStop != nil && !e.parentStop() {
			<-e.parentDone
		}
		close(e.joined)
	}()
}

// Close uses the smaller caller/shutdown budget, retains unfinished ownership,
// and never closes the injected Fanout. Repeated calls join the same cleanup.
func (e *Engine) Close(parent context.Context) error {
	e.stop()
	ctx, cancel := context.WithTimeout(parent, e.options.ShutdownTimeout)
	defer cancel()
	select {
	case <-e.joined:
		return nil
	default:
	}
	select {
	case <-e.joined:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
