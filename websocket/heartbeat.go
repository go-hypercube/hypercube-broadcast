package websocket

import (
	"context"
	"time"
)

func (c *connection) heartbeat() {
	defer c.workers.Done()
	ticker := time.NewTicker(c.gateway.options.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(c.ctx, c.gateway.options.PongTimeout)
			c.mu.Lock()
			c.awaitingPong = true
			c.mu.Unlock()
			err := c.socket.Ping(ctx)
			c.mu.Lock()
			c.awaitingPong = false
			c.mu.Unlock()
			cancel()
			if err != nil {
				c.cancel()
				return
			}
		}
	}
}
