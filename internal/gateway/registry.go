package gateway

import (
	"context"
	"sort"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/stream"
)

type command struct {
	client     *Client
	target     map[string]bool
	ctx        context.Context
	reconcile  bool
	restore    bool
	reply      chan error
	generation uint64
}

func (e *Engine) request(parent context.Context, cmd command) error {
	e.mu.Lock()
	session := e.current
	ready := session != nil && !e.closed && (cmd.reconcile || cmd.restore || e.health.State == stream.HealthConnected)
	e.mu.Unlock()
	if !ready {
		if cmd.reconcile {
			return nil
		}
		return broadcast.ErrUnavailable
	}
	// Queueing is part of the same operation budget. Link both the captured
	// session and the originating client before waiting for the registry owner.
	ctx, stopSession := linked(parent, session.life, e.options.OperationTimeout)
	defer stopSession()
	if cmd.client != nil {
		child, stopClient := linked(ctx, cmd.client.life, e.options.OperationTimeout)
		defer stopClient()
		ctx = child
	}
	cmd.ctx = ctx
	cmd.generation = session.generation
	cmd.reply = make(chan error, 1)
	select {
	case e.commands <- cmd:
	case <-ctx.Done():
		return e.cancelRequest(session, cmd, ctx.Err(), false)
	case <-e.life.Done():
		return broadcast.ErrClosed
	}
	select {
	case err := <-cmd.reply:
		return err
	case <-ctx.Done():
		return e.cancelRequest(session, cmd, ctx.Err(), true)
	case <-e.life.Done():
		return broadcast.ErrClosed
	}
}

func (e *Engine) cancelRequest(s *session, cmd command, cause error, dispatched bool) error {
	if cmd.client != nil {
		cmd.client.fail(cause, "change_canceled")
	}
	// Once dispatched a mutation may be in flight; the actor still owns and
	// joins that work. A failed cleanup wait must also fence its captured owner.
	if dispatched || cmd.reconcile {
		e.invalidate(s, cause)
	}
	if cmd.client != nil {
		cmd.client.mu.Lock()
		terminal := cmd.client.terminal
		cmd.client.mu.Unlock()
		// Session cancellation can race its reply. Preserve the already-committed
		// backend/terminal classification rather than replacing it with Canceled.
		return safe(cause, terminal)
	}
	return cause
}

// registry is the sole caller of backend mutation methods. It never holds
// Engine/client locks while waiting on a backend acknowledgment.
func (e *Engine) registry() {
	defer e.background.Done()
	for {
		select {
		case <-e.life.Done():
			return
		case cmd := <-e.commands:
			cmd.reply <- e.apply(cmd)
		case <-e.reconcileWake:
			e.reconcileDetached()
		}
	}
}

// reconcileDetached belongs to the registry owner, not a client transport or
// policy callback. One pending wakeup bounds work while preserving prompt removal
// even if that client's cleanup remains uncooperative.
func (e *Engine) reconcileDetached() {
	e.mu.Lock()
	s := e.current
	closed := e.closed
	e.mu.Unlock()
	if s == nil || closed {
		return
	}
	ctx, cancel := context.WithTimeout(e.life, e.options.OperationTimeout)
	defer cancel()
	if err := e.apply(command{ctx: ctx, generation: s.generation, reconcile: true}); err != nil {
		e.invalidate(s, err)
	}
}

func (e *Engine) channelCapacityLocked(extra map[string]bool) int {
	all := make(map[string]bool, len(e.refs)+len(e.remote)+len(extra))
	for ch := range e.refs {
		all[ch] = true
	}
	for ch := range e.remote {
		all[ch] = true
	}
	for ch := range e.provisional {
		all[ch] = true
	}
	for ch := range extra {
		all[ch] = true
	}
	return len(all)
}

func (e *Engine) apply(cmd command) error {
	if err := cmd.ctx.Err(); err != nil {
		return err
	}
	e.mu.Lock()
	s := e.current
	if s == nil || e.closed || s.generation != cmd.generation {
		e.mu.Unlock()
		if cmd.reconcile {
			return nil
		}
		return broadcast.ErrUnavailable
	}
	ctx, cancel := linked(cmd.ctx, s.life, e.options.OperationTimeout)
	e.mu.Unlock()
	defer cancel()
	if cmd.restore {
		return e.restore(ctx, s)
	}
	if err := e.reconcile(ctx, s); err != nil {
		return err
	}
	if cmd.reconcile {
		return nil
	}
	c := cmd.client
	e.mu.Lock()
	c.mu.Lock()
	if e.current != s || c.terminal != nil || c.life.Err() != nil || c.generation != 0 && c.generation != s.generation {
		c.mu.Unlock()
		e.mu.Unlock()
		return broadcast.ErrUnavailable
	}
	if e.channelCapacityLocked(cmd.target) > e.options.MaxActiveChannels {
		c.mu.Unlock()
		e.mu.Unlock()
		return stream.ErrCapacity
	}
	add, remove := []string{}, []string{}
	for ch := range cmd.target {
		if !e.remote[ch] {
			add = append(add, ch)
			e.provisional[ch] = true
		}
	}
	for ch := range c.members {
		if !cmd.target[ch] && e.refs[ch] == 1 {
			remove = append(remove, ch)
		}
	}
	c.generation = s.generation
	c.provisional = cmd.target
	e.clients[c] = true
	c.mu.Unlock()
	e.mu.Unlock()
	defer func() {
		e.mu.Lock()
		clear(e.provisional)
		e.mu.Unlock()
		c.mu.Lock()
		c.provisional = nil
		c.mu.Unlock()
	}()
	op, stop := linked(ctx, c.life, e.options.OperationTimeout)
	defer stop()
	sort.Strings(add)
	sort.Strings(remove)
	if len(add) > 0 {
		if err := s.sub.Subscribe(op, add...); err != nil {
			e.invalidate(s, err)
			return safe(broadcast.ErrUnavailable, err)
		}
	}
	if len(remove) > 0 {
		if err := s.sub.Unsubscribe(op, remove...); err != nil {
			e.invalidate(s, err)
			return safe(broadcast.ErrUnavailable, err)
		}
	}
	e.mu.Lock()
	c.mu.Lock()
	if e.current != s || c.terminal != nil || op.Err() != nil {
		c.mu.Unlock()
		e.mu.Unlock()
		e.invalidate(s, op.Err())
		return safe(broadcast.ErrUnavailable, op.Err())
	}
	for _, ch := range add {
		e.remote[ch] = true
	}
	for _, ch := range remove {
		delete(e.remote, ch)
	}
	if c.registered {
		for ch := range c.members {
			e.refs[ch]--
			if e.refs[ch] == 0 {
				delete(e.refs, ch)
			}
		}
	}
	for ch := range cmd.target {
		e.refs[ch]++
	}
	c.members = cmd.target
	c.registered = true
	c.discardLocked(cmd.target)
	c.mu.Unlock()
	e.mu.Unlock()
	return nil
}

// restore acknowledges the still-current desired references, then rechecks them
// after every remote wait. Closing old clients can remove references while an
// acknowledgment is pending; their abandoned topics are removed before ready.
func (e *Engine) restore(ctx context.Context, s *session) error {
	for {
		if err := ctx.Err(); err != nil {
			e.invalidate(s, err)
			return safe(broadcast.ErrUnavailable, err)
		}
		e.mu.Lock()
		if e.current != s || s.generation != e.generation || e.closed {
			e.mu.Unlock()
			return broadcast.ErrUnavailable
		}
		add, remove := []string{}, []string{}
		for ch := range e.refs {
			if !e.remote[ch] {
				add = append(add, ch)
			}
		}
		for ch := range e.remote {
			if e.refs[ch] == 0 {
				remove = append(remove, ch)
			}
		}
		e.mu.Unlock()
		if len(add) == 0 && len(remove) == 0 {
			return nil
		}
		sort.Strings(add)
		sort.Strings(remove)
		if len(add) > 0 {
			if err := s.sub.Subscribe(ctx, add...); err != nil {
				e.invalidate(s, err)
				return safe(broadcast.ErrUnavailable, err)
			}
		}
		if len(remove) > 0 {
			if err := s.sub.Unsubscribe(ctx, remove...); err != nil {
				e.invalidate(s, err)
				return safe(broadcast.ErrUnavailable, err)
			}
		}
		e.mu.Lock()
		if e.current != s {
			e.mu.Unlock()
			return broadcast.ErrUnavailable
		}
		for _, ch := range add {
			e.remote[ch] = true
		}
		for _, ch := range remove {
			delete(e.remote, ch)
		}
		e.mu.Unlock()
	}
}

// reconcile releases acknowledged remote topics with no remaining logical owner.
func (e *Engine) reconcile(ctx context.Context, s *session) error {
	e.mu.Lock()
	remove := []string{}
	for ch := range e.remote {
		if e.refs[ch] == 0 {
			remove = append(remove, ch)
		}
	}
	e.mu.Unlock()
	if len(remove) == 0 {
		return nil
	}
	sort.Strings(remove)
	if err := s.sub.Unsubscribe(ctx, remove...); err != nil {
		e.invalidate(s, err)
		return safe(broadcast.ErrUnavailable, err)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.current != s {
		return broadcast.ErrUnavailable
	}
	for _, ch := range remove {
		delete(e.remote, ch)
	}
	return nil
}
