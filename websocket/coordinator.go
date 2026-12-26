package websocket

import (
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

func (c *connection) coordinate() {
	check := time.NewTicker(c.gateway.options.RecheckInterval)
	defer check.Stop()
	for {
		select {
		case <-c.client.Done():
			c.terminal()
			return
		default:
		}
		if _, err := c.client.Check(c.ctx, nil); err != nil {
			c.terminal()
			return
		}
		event, ok, err := c.client.Poll()
		if err != nil {
			c.terminal()
			return
		}
		if ok {
			if _, err = c.client.Check(c.ctx, &event); err != nil {
				c.terminal()
				return
			}
			raw, err := broadcast.EncodeEvent(event, c.gateway.options.MaxEventBytes)
			if err != nil {
				return
			}
			frame := append([]byte(`{"type":"broadcast","event":`), raw...)
			frame = append(frame, '}')
			if c.write(c.ctx, frame) != nil {
				return
			}
			continue
		}
		select {
		case <-c.client.Done():
			c.terminal()
			return
		case <-c.ctx.Done():
			return
		case <-c.readFailure:
			c.mu.Lock()
			code := c.failure
			c.mu.Unlock()
			if code != 0 {
				c.close(code, "invalid_message")
			}
			return
		case <-check.C:
		case <-c.client.Wake():
		case cmd := <-c.inbound:
			if cmd.Type == "request" {
				if !c.request(cmd) {
					return
				}
			} else {
				if _, err = c.client.AuthenticateCommand(c.ctx); err != nil {
					c.terminal()
					return
				}
				if c.write(c.ctx, encodeError(cmd.ID, ErrUnknownAction, c.gateway.options.MaxResultBytes)) != nil {
					return
				}
			}
		}
	}
}
