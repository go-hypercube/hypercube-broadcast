package websocket

import (
	"encoding/json"
	"time"
	"unicode/utf8"

	sdk "github.com/coder/websocket"
)

func (c *connection) failInbound(code sdk.StatusCode) {
	c.mu.Lock()
	if c.failure == 0 {
		c.failure = code
		close(c.violation)
	}
	c.mu.Unlock()
	c.cancelApplication()
	c.interrupt()
}

func (c *connection) admit(cmd command, bytes int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failure != 0 || bytes > c.gateway.options.InboundBufferBytes-c.inboundBytes {
		return false
	}
	cmd.bytes = bytes
	select {
	case c.inbound <- cmd:
		c.inboundBytes += bytes
		return true
	default:
		return false
	}
}
func (c *connection) take(cmd command) { c.mu.Lock(); c.inboundBytes -= cmd.bytes; c.mu.Unlock() }
func (c *connection) read() {
	defer c.workers.Done()
	defer close(c.readFailure)
	defer func() {
		c.mu.Lock()
		failed := c.failure != 0
		c.mu.Unlock()
		if !failed {
			c.cancel()
		}
	}()
	next := uint64(1)
	for {
		kind, raw, err := c.socket.Read(c.ctx)
		if err != nil {
			return
		}
		if !c.rate.allow(time.Now()) {
			c.failInbound(sdk.StatusPolicyViolation)
			return
		}
		if kind != sdk.MessageText {
			c.failInbound(sdk.StatusUnsupportedData)
			return
		}
		if !utf8.Valid(raw) || !json.Valid(raw) {
			c.failInbound(sdk.StatusInvalidFramePayloadData)
			return
		}
		cmd, err := decodeCommand(raw, next, c.gateway.options)
		if err != nil {
			c.failInbound(sdk.StatusPolicyViolation)
			return
		}
		next++
		if !c.admit(cmd, len(raw)) {
			c.failInbound(sdk.StatusPolicyViolation)
			return
		}
	}
}
