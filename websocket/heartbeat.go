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
			err := c.socket.Ping(ctx)
			cancel()
			if err != nil {
				c.cancel()
				return
			}
		}
	}
}
