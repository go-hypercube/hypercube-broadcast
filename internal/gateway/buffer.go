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
