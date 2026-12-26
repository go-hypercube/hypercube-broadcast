package gateway

import (
	"context"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// queuedEvent is immutable internal storage. Independent public Data is decoded
// on delivery; a shared raw encoding may be retained by several bounded clients.
type queuedEvent struct {
	channel string
	raw     []byte
}

func (c *Client) enqueue(generation uint64, channel string, raw []byte) {
	c.mu.Lock()
	if c.terminal != nil || c.generation != generation || !c.members[channel] && !c.provisional[channel] {
		c.mu.Unlock()
		return
	}
	if len(c.queue) >= c.engine.options.ClientBufferEvents || len(raw) > c.engine.options.ClientBufferBytes-c.bytes {
		c.mu.Unlock()
		c.fail(broadcast.ErrSlowConsumer, "slow_consumer")
		return
	}
	c.queue = append(c.queue, queuedEvent{channel: channel, raw: raw})
	c.bytes += len(raw)
	c.mu.Unlock()
	select {
	case c.notify <- struct{}{}:
	default:
	}
}

func (c *Client) discardLocked(target map[string]bool) {
	kept := c.queue[:0]
	for _, q := range c.queue {
		if target[q.channel] {
			kept = append(kept, q)
		} else {
			c.bytes -= len(q.raw)
		}
	}
	clear(c.queue[len(kept):])
	c.queue = kept
	if len(c.queue) == 0 {
		c.queue = nil
	}
}

// Next has one consumer and always prefers terminal state over queued broadcasts.
// Its caller context affects only this wait, never a healthy connection lifetime.
func (c *Client) Next(ctx context.Context) (broadcast.Event, error) {
	for {
		c.mu.Lock()
		if c.terminal != nil {
			err := c.terminal
			c.mu.Unlock()
			return broadcast.Event{}, err
		}
		if err := c.life.Err(); err != nil {
			c.mu.Unlock()
			c.fail(err, "expired")
			continue
		}
		if err := ctx.Err(); err != nil {
			c.mu.Unlock()
			return broadcast.Event{}, err
		}
		if len(c.queue) > 0 {
			q := c.queue[0]
			c.queue[0] = queuedEvent{}
			c.queue = c.queue[1:]
			c.bytes -= len(q.raw)
			if len(c.queue) == 0 {
				c.queue = nil
			}
			c.mu.Unlock()
			return broadcast.DecodeEvent(q.raw, c.engine.options.MaxEventBytes)
		}
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return broadcast.Event{}, ctx.Err()
		case <-c.life.Done():
		case <-c.notify:
		}
	}
}

// Done signals terminal connection lifetime independently of queue notification.
func (c *Client) Done() <-chan struct{} { return c.life.Done() }

// Wake coalesces queue notifications for one select-based transport coordinator.
// Drain Poll until empty; a stale notification is harmless. It is never closed.
func (c *Client) Wake() <-chan struct{} { return c.notify }

// Poll retrieves one queued event without waiting or starting a forwarding
// worker. Like Next, it has one consumer and prefers terminal state.
func (c *Client) Poll() (broadcast.Event, bool, error) {
	c.mu.Lock()
	if c.terminal != nil {
		err := c.terminal
		c.mu.Unlock()
		return broadcast.Event{}, false, err
	}
	if err := c.life.Err(); err != nil {
		c.mu.Unlock()
		c.fail(err, "expired")
		return broadcast.Event{}, false, err
	}
	if len(c.queue) == 0 {
		c.mu.Unlock()
		return broadcast.Event{}, false, nil
	}
	q := c.queue[0]
	c.queue[0] = queuedEvent{}
	c.queue = c.queue[1:]
	c.bytes -= len(q.raw)
	if len(c.queue) == 0 {
		c.queue = nil
	}
	c.mu.Unlock()
	e, err := broadcast.DecodeEvent(q.raw, c.engine.options.MaxEventBytes)
	return e, true, err
}

// Context supplies the read-only client lifetime for transport callback budgets.
// Adapters must not use it as the socket reader context: terminal controls need
// a separate bounded write opportunity after policy termination.
func (c *Client) Context() context.Context { return c.life }
