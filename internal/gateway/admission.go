package gateway

import (
	"context"
	"errors"
	"net/http"
	"sort"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/httpgate"
	"github.com/go-hypercube/hypercube-broadcast/stream"
)

// reservation counts pending callback work and authenticated pending clients.
// All fields, including one-time release, are guarded by Engine.mu.
type reservation struct {
	engine         *Engine
	subject        string
	released       bool
	held           bool // held retains capacity while a transport finishes its terminal response.
	pendingRelease bool // pendingRelease records completed engine cleanup while held.
}

func (e *Engine) reserve() (*reservation, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil, broadcast.ErrClosed
	}
	if e.slots >= e.options.MaxConnections {
		return nil, stream.ErrCapacity
	}
	e.slots++
	return &reservation{engine: e}, nil
}

func (r *reservation) identify(subject string) error {
	e := r.engine
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed || r.released {
		return broadcast.ErrClosed
	}
	if e.subjects[subject] >= e.options.MaxConnectionsPerIdentity {
		return stream.ErrCapacity
	}
	e.subjects[subject]++
	r.subject = subject
	return nil
}

func (r *reservation) releaseLocked() {
	if r.held {
		r.pendingRelease = true
		return
	}
	if r.released {
		return
	}
	r.released = true
	e := r.engine
	e.slots--
	if r.subject != "" {
		e.subjects[r.subject]--
		if e.subjects[r.subject] == 0 {
			delete(e.subjects, r.subject)
		}
	}
}
func (r *reservation) release() { r.engine.mu.Lock(); r.releaseLocked(); r.engine.mu.Unlock() }

// releaseHold belongs to the synchronous transport handler, after client cleanup
// and all terminal writes have joined. It is safe before or after cleanup.
func (r *reservation) releaseHold() {
	r.engine.mu.Lock()
	defer r.engine.mu.Unlock()
	r.held = false
	if r.pendingRelease {
		r.releaseLocked()
	}
}

// callback executes synchronously in the tracked caller. An uncooperative
// function remains owned, and an expired context is checked even after nil return.
func callback(ctx context.Context, fn func() error) (err error) {
	defer func() {
		if value := recover(); value != nil {
			cause, _ := value.(error)
			err = safe(broadcast.ErrUnavailable, cause)
		}
	}()
	if err = ctx.Err(); err != nil {
		return safe(broadcast.ErrUnavailable, err)
	}
	err = fn()
	if timeout := ctx.Err(); timeout != nil {
		return safe(broadcast.ErrUnavailable, timeout, err)
	}
	return err
}

func policyError(err error) error {
	if err == nil {
		return nil
	}
	if operational(err) {
		return safe(broadcast.ErrUnavailable, err)
	}
	if errors.Is(err, stream.ErrUnauthenticated) || errors.Is(err, stream.ErrForbidden) {
		return safe(err)
	}
	return safe(broadcast.ErrUnavailable, err)
}

// operational takes precedence over retained diagnostic denial causes. A panic
// or timeout is not an authoritative authorization decision.
func operational(err error) bool {
	return errors.Is(err, broadcast.ErrUnavailable) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func (e *Engine) authenticate(ctx context.Context, r *http.Request) (stream.Identity, error) {
	var id stream.Identity
	err := callback(ctx, func() error { var err error; id, err = e.options.Authenticate(ctx, r); return err })
	if err != nil {
		return stream.Identity{}, policyError(err)
	}
	if id.Subject == "" {
		return stream.Identity{}, stream.ErrUnauthenticated
	}
	return id, nil
}

func (e *Engine) authorize(ctx context.Context, id stream.Identity, channels []string) error {
	for _, channel := range channels {
		if err := callback(ctx, func() error { return e.options.Authorize(ctx, id, channel) }); err != nil {
			return policyError(err)
		}
	}
	return nil
}

func (e *Engine) input(r *http.Request, channels []string) ([]string, error) {
	if err := httpgate.Validate(r, channels, httpgate.Limits{AllowEmpty: e.options.AllowEmptyChannels, MaxURLBytes: e.options.MaxURLBytes, MaxChannels: e.options.MaxChannelsPerConnection}); err != nil {
		return nil, err
	}
	unique := make(map[string]bool, len(channels))
	for _, ch := range channels {
		unique[ch] = true
	}
	out := make([]string, 0, len(unique))
	for ch := range unique {
		out = append(out, ch)
	}
	sort.Strings(out)
	return out, nil
}

// admissionPolicy uses one complete batch budget, including origin and every
// channel authorization, with global/per-subject reservations already counted.
func (e *Engine) admissionPolicy(ctx context.Context, r *http.Request, channels []string, reserved *reservation) (stream.Identity, error) {
	if err := callback(ctx, func() error { return e.options.CheckOrigin(ctx, r) }); err != nil {
		return stream.Identity{}, policyError(err)
	}
	id, err := e.authenticate(ctx, r)
	if err != nil {
		return stream.Identity{}, err
	}
	if err = reserved.identify(id.Subject); err != nil {
		return stream.Identity{}, err
	}
	if err = e.authorize(ctx, id, channels); err != nil {
		return stream.Identity{}, err
	}
	return id, nil
}

// Admit's context bounds only admission. The original request context and Engine
// lifetime own the returned client, never this temporary callback/handshake budget.
func (e *Engine) Admit(parent context.Context, r *http.Request, channels []string) (*Client, error) {
	return e.admit(parent, r, channels, false)
}

// AdmitHeld transfers an additional capacity lease to the transport. Release it
// after Client.Close and all final writes; engine cleanup still joins independently.
func (e *Engine) AdmitHeld(parent context.Context, r *http.Request, channels []string) (*Client, func(), error) {
	client, err := e.admit(parent, r, channels, true)
	if err != nil {
		return nil, nil, err
	}
	return client, client.reservation.releaseHold, nil
}

func (e *Engine) admit(parent context.Context, r *http.Request, channels []string, held bool) (client *Client, result error) {
	if err := e.begin(); err != nil {
		return nil, err
	}
	defer e.ops.Done()
	channels, err := e.input(r, channels)
	if err != nil {
		return nil, err
	}
	reserved, err := e.reserve()
	if err != nil {
		return nil, err
	}
	reserved.held = held // Private until newClient publishes the reservation.
	transferred := false
	defer func() {
		if result != nil {
			reserved.releaseHold()
		}
		if !transferred {
			reserved.release()
		}
	}()
	ctx, cancel := linked(parent, e.life, e.options.CallbackTimeout)
	id, err := e.admissionPolicy(ctx, r, channels, reserved)
	cancel()
	if err != nil {
		return nil, err
	}
	e.mu.Lock()
	ready := e.current != nil && !e.closed && e.health.State == stream.HealthConnected
	e.mu.Unlock()
	if !ready {
		return nil, broadcast.ErrUnavailable
	}
	c := e.newClient(r, id, reserved)
	transferred = true
	if err = e.request(parent, command{client: c, target: channelSet(channels)}); err != nil {
		c.fail(err, "admission_failed")
		return nil, err
	}
	return c, nil
}

// Probe performs finite policy/readiness/capacity checks without creating a
// client, session, channel reference, timer loop or persistent reservation.
func (e *Engine) Probe(parent context.Context, r *http.Request, channels []string) error {
	if err := e.begin(); err != nil {
		return err
	}
	defer e.ops.Done()
	channels, err := e.input(r, channels)
	if err != nil {
		return err
	}
	reserved, err := e.reserve()
	if err != nil {
		return err
	}
	defer reserved.release()
	ctx, cancel := linked(parent, e.life, e.options.CallbackTimeout)
	defer cancel()
	if _, err = e.admissionPolicy(ctx, r, channels, reserved); err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.current == nil || e.closed || e.health.State != stream.HealthConnected {
		return broadcast.ErrUnavailable
	}
	if e.channelCapacityLocked(channelSet(channels)) > e.options.MaxActiveChannels {
		return stream.ErrCapacity
	}
	return nil
}

func channelSet(channels []string) map[string]bool {
	set := make(map[string]bool, len(channels))
	for _, ch := range channels {
		set[ch] = true
	}
	return set
}
