package websocket

import "context"

// Close stops admission, interrupts clients and joins HTTP coordinators and the
// engine within the smaller caller/configured budget. It may be called again to
// finish joining after a timeout. It never closes the borrowed Fanout.
func (g *Gateway) Close(parent context.Context) error {
	ctx, cancel := context.WithTimeout(parent, g.options.ShutdownTimeout)
	defer cancel()
	g.mu.Lock()
	if !g.closed {
		g.closed = true
		g.cancel()
		go func() {
			g.handlers.Wait()
			if g.parentStop != nil && !g.parentStop() {
				<-g.parentDone
			}
			close(g.joined)
		}()
	}
	g.mu.Unlock()
	if err := g.engine.Close(ctx); err != nil {
		return err
	}
	select {
	case <-g.joined:
		return nil
	default:
	}
	select {
	case <-g.joined:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
