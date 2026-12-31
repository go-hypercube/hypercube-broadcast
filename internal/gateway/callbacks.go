package gateway

import (
	"context"
	"errors"
	"sort"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/stream"
)

// errIdentityChanged retains the shared unauthenticated sentinel while allowing
// adapters to send the distinct terminal identity-change control.
var errIdentityChanged = errors.New("broadcast gateway: identity changed")

// authenticateLocked runs under the connection coordinator's policy gate, never
// a state mutex. The Subject is stable; Value is replaced by a fresh immutable
// application snapshot. The original request and lifetime remain unchanged.
func (c *Client) authenticateLocked(ctx context.Context) (stream.Identity, error) {
	id, err := c.engine.authenticate(ctx, c.request)
	if err != nil {
		return stream.Identity{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.terminal != nil {
		return stream.Identity{}, c.terminal
	}
	if id.Subject != c.identity.Subject {
		return stream.Identity{}, safe(stream.ErrUnauthenticated, errIdentityChanged)
	}
	c.identity = id
	return id, nil
}

// AuthenticateCommand always reloads identity, independent of broadcast policy.
// Action/channel authorization remains a separate step in the same coordinator.
func (c *Client) AuthenticateCommand(parent context.Context) (stream.Identity, error) {
	if err := c.beginPolicy(); err != nil {
		return stream.Identity{}, err
	}
	defer c.operations.Done()
	ctx, cancel := linked(parent, c.life, c.engine.options.CallbackTimeout)
	defer cancel()
	if err := acquire(ctx, c.policy); err != nil {
		c.fail(err, "authentication_failed")
		return stream.Identity{}, err
	}
	defer func() { c.policy <- struct{}{} }()
	id, err := c.authenticateLocked(ctx)
	if err != nil {
		c.fail(err, "authentication_failed")
		return stream.Identity{}, err
	}
	return id, nil
}

// Check performs any due all-channel recheck and, for every_event, fresh
// authentication/event authorization immediately before this event is written.
// Passing nil performs an idle due check. One budget bounds the complete batch.
func (c *Client) Check(parent context.Context, event *broadcast.Event) (identity stream.Identity, result error) {
	parent, finish := broadcast.StartOperation(parent, c.engine.options.Instrumentation, "gateway.check", "internal")
	defer finish(&result)
	if err := c.beginPolicy(); err != nil {
		return stream.Identity{}, err
	}
	defer c.operations.Done()
	ctx, cancel := linked(parent, c.life, c.engine.options.CallbackTimeout)
	defer cancel()
	if err := acquire(ctx, c.policy); err != nil {
		c.fail(err, "policy_failed")
		return stream.Identity{}, err
	}
	defer func() { c.policy <- struct{}{} }()
	c.mu.Lock()
	if c.terminal != nil {
		err := c.terminal
		c.mu.Unlock()
		return stream.Identity{}, err
	}
	if event != nil && !c.members[event.Channel] {
		c.mu.Unlock()
		c.fail(stream.ErrForbidden, "forbidden")
		return stream.Identity{}, stream.ErrForbidden
	}
	id := c.identity
	due := c.engine.options.Reauthorization != stream.ReauthorizeOnConnect && c.engine.options.clock.Now().Sub(c.lastCheck) >= c.engine.options.RecheckInterval
	perEvent := event != nil && c.engine.options.Reauthorization == stream.ReauthorizeEveryEvent
	channels := make([]string, 0, len(c.members))
	if due {
		for ch := range c.members {
			channels = append(channels, ch)
		}
	}
	c.mu.Unlock()
	if !due && !perEvent {
		return id, nil
	}
	id, err := c.authenticateLocked(ctx)
	if err == nil && due {
		sort.Strings(channels)
		err = c.engine.authorize(ctx, id, channels)
	}
	if err == nil && perEvent {
		err = c.engine.authorize(ctx, id, []string{event.Channel})
	}
	if err != nil {
		c.fail(err, "policy_failed")
		return stream.Identity{}, err
	}
	c.mu.Lock()
	if c.terminal != nil {
		err = c.terminal
	} else if due {
		c.lastCheck = c.engine.options.clock.Now()
	}
	c.mu.Unlock()
	if err != nil {
		return stream.Identity{}, err
	}
	return id, nil
}
