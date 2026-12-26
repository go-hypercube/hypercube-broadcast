package gateway

import (
	"context"
	"errors"
	"net/http"
	"sort"
	"sync"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/stream"
)

// Termination contains only fixed categories suitable for transport controls.
type Termination struct{ Reason, Category string }

// Client owns bounded immutable encodings and one coordinator's serial policy
// work. Engine registry state uses Engine.mu, client state uses mu; when both
// are needed the order is Engine.mu then Client.mu. No callback runs locked.
type Client struct {
	engine                                         *Engine
	request                                        *http.Request
	reservation                                    *reservation
	life                                           context.Context
	cancel                                         context.CancelFunc
	stopEngine                                     func() bool
	engineDone                                     chan struct{}
	mu                                             sync.Mutex
	identity                                       stream.Identity
	members, provisional                           map[string]bool
	registered                                     bool
	generation                                     uint64
	terminal                                       error
	termination                                    Termination
	queue                                          []queuedEvent
	bytes                                          int
	notify                                         chan struct{}
	policy                                         chan struct{}
	operations                                     sync.WaitGroup
	joined                                         chan struct{}
	lastCheck                                      time.Time
	interrupt                                      func() // interrupt is borrowed until its once-only invocation joins.
	interruptInstalled, interruptStarted, finished bool
	interruptDone                                  chan struct{}
}

func (e *Engine) newClient(r *http.Request, id stream.Identity, reserved *reservation) *Client {
	life, cancel := context.WithTimeout(r.Context(), e.options.MaxConnectionLifetime)
	c := &Client{engine: e, reservation: reserved, life: life, cancel: cancel, identity: id, members: make(map[string]bool), notify: make(chan struct{}, 1), policy: make(chan struct{}, 1), joined: make(chan struct{}), engineDone: make(chan struct{}), lastCheck: e.options.clock.Now()}
	c.request = r.Clone(life)
	c.policy <- struct{}{}
	c.stopEngine = context.AfterFunc(e.life, func() { defer close(c.engineDone); cancel() })
	if e.life.Err() != nil {
		cancel()
	}
	// The current admission reservation keeps the counter positive while this
	// new lifecycle owner is transferred, even if Close raced callback return.
	e.ops.Add(1)
	go c.cleanup()
	return c
}

func (c *Client) fail(err error, reason string) {
	c.mu.Lock()
	c.setFailureLocked(err, reason)
	c.mu.Unlock()
	c.cancel()
	c.engine.detach(c)
}

// setFailureLocked changes only bounded state; cancellation/hooks run unlocked.
func (c *Client) setFailureLocked(err error, reason string) {
	if c.terminal == nil {
		c.terminal = err
		c.queue = nil
		c.bytes = 0
		category := reason
		switch {
		case errors.Is(err, broadcast.ErrUnavailable):
			category = "unavailable"
		case errors.Is(err, errIdentityChanged):
			category = "identity_changed"
		case errors.Is(err, stream.ErrUnauthenticated):
			category = "unauthenticated"
		case errors.Is(err, stream.ErrForbidden):
			category = "forbidden"
		case errors.Is(err, broadcast.ErrSlowConsumer):
			category = "slow_consumer"
		case operational(err) && reason != "expired":
			category = "unavailable"
		case errors.Is(err, broadcast.ErrClosed):
			category = "closed"
		}
		c.termination = Termination{Reason: reason, Category: category}
	}
}

// detach releases logical channel references without waiting for browser/network
// work. Capacity remains reserved until cleanup actually joins all owned work.
func (e *Engine) detach(c *Client) {
	e.mu.Lock()
	defer e.mu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	if e.clients[c] {
		delete(e.clients, c)
		if c.registered {
			removed := false
			for ch := range c.members {
				e.refs[ch]--
				if e.refs[ch] == 0 {
					delete(e.refs, ch)
					removed = true
				}
			}
			c.registered = false
			if removed && !e.closed {
				select {
				case e.reconcileWake <- struct{}{}:
				default:
				}
			}
		}
	}
}

func (c *Client) cleanup() {
	defer c.engine.ops.Done()
	defer c.complete()
	<-c.life.Done()
	c.fail(c.life.Err(), "expired")
	c.runInterrupt()
	c.operations.Wait()
	ctx, cancel := context.WithTimeout(c.engine.life, c.engine.options.OperationTimeout)
	_ = c.engine.request(ctx, command{reconcile: true})
	cancel()
	if !c.stopEngine() {
		<-c.engineDone
	}
}

func (c *Client) beginPolicy() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.terminal != nil {
		return c.terminal
	}
	c.operations.Add(1)
	return nil
}

// Change authenticates and authorizes the complete addition set before reserving
// or changing remote membership, even for already-shared physical topics.
func (c *Client) Change(parent context.Context, add, remove []string) error {
	if err := c.beginPolicy(); err != nil {
		return err
	}
	defer c.operations.Done()
	if len(add) > c.engine.options.MaxChannelsPerConnection || len(remove) > c.engine.options.MaxChannelsPerConnection {
		return broadcast.ErrInvalidEvent
	}
	adds, removes := channelSet(add), channelSet(remove)
	for ch := range adds {
		if removes[ch] {
			return broadcast.ErrInvalidEvent
		}
		if _, err := broadcast.ChannelTopic("validation", ch); err != nil {
			return err
		}
	}
	for ch := range removes {
		if _, err := broadcast.ChannelTopic("validation", ch); err != nil {
			return err
		}
	}
	ctx, cancel := linked(parent, c.life, c.engine.options.CallbackTimeout)
	if err := acquire(ctx, c.policy); err != nil {
		cancel()
		c.fail(err, "policy_failed")
		return err
	}
	defer func() { c.policy <- struct{}{} }()
	id, err := c.authenticateLocked(ctx)
	if err != nil {
		cancel()
		c.fail(err, "authentication_failed")
		return err
	}
	channels := make([]string, 0, len(adds))
	for ch := range adds {
		channels = append(channels, ch)
	}
	sort.Strings(channels)
	err = c.engine.authorize(ctx, id, channels)
	cancel()
	if err != nil {
		if operational(err) || !errors.Is(err, stream.ErrForbidden) {
			c.fail(err, "policy_failed")
		}
		return err
	}
	c.mu.Lock()
	target := make(map[string]bool, len(c.members)+len(adds))
	for ch := range c.members {
		target[ch] = true
	}
	c.mu.Unlock()
	for ch := range adds {
		target[ch] = true
	}
	for ch := range removes {
		delete(target, ch)
	}
	if len(target) > c.engine.options.MaxChannelsPerConnection {
		return stream.ErrCapacity
	}
	return c.engine.request(parent, command{client: c, target: target})
}

// Termination reads fixed terminal priority without serializing diagnostic causes.
func (c *Client) Termination() Termination { c.mu.Lock(); defer c.mu.Unlock(); return c.termination }

// Close ends the client lifetime and continues joining a prior timed-out close.
func (c *Client) Close(ctx context.Context) error {
	c.fail(broadcast.ErrClosed, "closed")
	select {
	case <-c.joined:
		return nil
	default:
	}
	select {
	case <-c.joined:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
