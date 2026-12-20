// Package testkit provides owned, bounded gateway contract fixtures without a
// concrete production backend dependency.
package testkit

import (
	"context"
	"sync"
	"sync/atomic"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// Change exposes a real acknowledgment boundary to a controlling test.
type Change struct {
	Kind     string
	Channels []string
	Reply    chan error
}

// Fanout implements independent sessions, controllable changes and observable
// resource ownership. Tests must join engine users before releasing the fixture.
type Fanout struct {
	BeforeOpen  func(context.Context) error
	BeforeClose func(context.Context) error
	OpenCount   atomic.Int32
	// BeforeChange is installed before use; a test may retain this callback to
	// prove that an uncooperative backend keeps the gateway's ownership alive.
	BeforeChange func(context.Context, Change) error
	Manual       atomic.Bool
	Changes      chan Change
	Closed       atomic.Int32
	mu           sync.Mutex
	sessions     []*Session
	history      []Change
}

// NewFanout creates fixed-size event/change queues.
func NewFanout() *Fanout { return &Fanout{Changes: make(chan Change, 64)} }

// Open retains the supplied lifetime without any concrete driver.
func (f *Fanout) Open(ctx context.Context) (broadcast.Subscription, error) {
	f.OpenCount.Add(1)
	if f.BeforeOpen != nil {
		if err := f.BeforeOpen(ctx); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	life, cancel := context.WithCancel(ctx)
	s := &Session{fanout: f, life: life, cancel: cancel, members: make(map[string]bool), events: make(chan broadcast.Event, 64), failures: make(chan error, 1)}
	f.mu.Lock()
	f.sessions = append(f.sessions, s)
	f.mu.Unlock()
	return s, nil
}

// History returns immutable snapshots of the limited test's observed changes.
func (f *Fanout) History() []Change {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]Change, len(f.history))
	copy(out, f.history)
	return out
}

// Latest returns the most recently established session.
func (f *Fanout) Latest() *Session {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.sessions) == 0 {
		return nil
	}
	return f.sessions[len(f.sessions)-1]
}

// Publish sends independent data only to sessions with an acknowledged member.
func (f *Fanout) Publish(ctx context.Context, e broadcast.Event) error {
	f.mu.Lock()
	sessions := append([]*Session(nil), f.sessions...)
	f.mu.Unlock()
	for _, s := range sessions {
		s.mu.Lock()
		member := s.members[e.Channel]
		s.mu.Unlock()
		if member {
			if err := s.Emit(ctx, e.Clone()); err != nil && s.life.Err() == nil {
				return err
			}
		}
	}
	return nil
}

// Close records forbidden ownership transfer, then interrupts fixture resources.
func (f *Fanout) Close(context.Context) error {
	f.Closed.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, s := range f.sessions {
		s.cancel()
	}
	return nil
}

// Session owns a bounded event stream and exact membership state.
type Session struct {
	fanout   *Fanout
	life     context.Context
	cancel   context.CancelFunc
	mu       sync.Mutex
	members  map[string]bool
	events   chan broadcast.Event
	failures chan error
}

func (s *Session) change(ctx context.Context, kind string, channels []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	call := Change{Kind: kind, Channels: append([]string(nil), channels...), Reply: make(chan error, 1)}
	s.fanout.mu.Lock()
	s.fanout.history = append(s.fanout.history, call)
	s.fanout.mu.Unlock()
	select {
	case s.fanout.Changes <- call:
	default:
		return broadcast.ErrSlowConsumer
	}
	if s.fanout.BeforeChange != nil {
		if err := s.fanout.BeforeChange(ctx, call); err != nil {
			return err
		}
	}
	if s.fanout.Manual.Load() {
		select {
		case err := <-call.Reply:
			if err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		case <-s.life.Done():
			return s.life.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, channel := range channels {
		if kind == "subscribe" {
			s.members[channel] = true
		} else {
			delete(s.members, channel)
		}
	}
	return nil
}

// Subscribe waits for the fixture's per-batch acknowledgment.
func (s *Session) Subscribe(ctx context.Context, channels ...string) error {
	return s.change(ctx, "subscribe", channels)
}

// Unsubscribe waits for the same independently controlled removal boundary.
func (s *Session) Unsubscribe(ctx context.Context, channels ...string) error {
	return s.change(ctx, "unsubscribe", channels)
}

// Emit injects an event, including deliberately malformed test envelopes.
func (s *Session) Emit(ctx context.Context, e broadcast.Event) error {
	select {
	case <-s.life.Done():
		return s.life.Err()
	default:
	}
	select {
	case s.events <- e:
		return nil
	case <-s.life.Done():
		return s.life.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Fail interrupts Receive with a preserved diagnostic identity.
func (s *Session) Fail(err error) {
	select {
	case s.failures <- err:
	default:
	}
}

// Receive owns one bounded fixture read, without hidden restoration.
func (s *Session) Receive(ctx context.Context) (broadcast.Event, error) {
	select {
	case err := <-s.failures:
		return broadcast.Event{}, err
	default:
	}
	select {
	case e := <-s.events:
		return e, nil
	case err := <-s.failures:
		return broadcast.Event{}, err
	case <-s.life.Done():
		return broadcast.Event{}, s.life.Err()
	case <-ctx.Done():
		return broadcast.Event{}, ctx.Err()
	}
}

// Close releases only this borrowed fanout's owned session.
func (s *Session) Close(ctx context.Context) error {
	s.cancel()
	if s.fanout.BeforeClose != nil {
		return s.fanout.BeforeClose(ctx)
	}
	return nil
}
