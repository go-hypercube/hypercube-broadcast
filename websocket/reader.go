package websocket

import sdk "github.com/coder/websocket"

func (c *connection) read() {
	defer c.workers.Done()
	defer c.cancel()
	defer close(c.readFailure)
	next := uint64(1)
	for {
		kind, raw, err := c.socket.Read(c.ctx)
		if err != nil {
			return
		}
		code := sdk.StatusPolicyViolation
		if kind != sdk.MessageText {
			code = sdk.StatusUnsupportedData
		} else {
			command, err := decodeCommand(raw, next, c.gateway.options)
			if err == nil {
				next++
				select {
				case c.inbound <- command:
					continue
				default:
				}
			} else {
				code = sdk.StatusInvalidFramePayloadData
			}
		}
		c.mu.Lock()
		c.failure = code
		c.mu.Unlock()
		return
	}
}
