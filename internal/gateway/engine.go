package gateway

import (
	"context"
	"sync"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/stream"
)

// Engine borrows Fanout and callback dependencies until Close joins all users.
// Registry commands and backend changes have one owner; callbacks run unlocked.
type Engine struct {
	options         Options
	fanout          broadcast.Fanout
	life            context.Context
	cancel          context.CancelFunc
	mu              sync.Mutex
	started, closed bool
	generation      uint64
	current         *session
	refs            map[string]int
	remote          map[string]bool
	provisional     map[string]bool
	clients         map[*Client]bool
	slots           int
	subjects        map[string]int
	health          stream.Health
	notifications   chan stream.Health
	commands        chan command
	reconcileWake   chan struct{} // one coalesced last-reference cleanup request, independent of client hooks.
	ops, background sync.WaitGroup
	joined          chan struct{}
	parentStop      func() bool
	parentDone      chan struct{}
}

type session struct {
	sub        broadcast.Subscription
	life       context.Context
	cancel     context.CancelFunc
	generation uint64
	done       chan struct{}
}

// New validates without I/O, workers, callbacks or collaborator ownership transfer.
func New(f broadcast.Fanout, o Options) (*Engine, error) {
	if nilValue(f) {
		return nil, broadcast.ErrInvalidOptions
	}
	o, err := normalize(o)
	if err != nil {
		return nil, err
	}
	life, cancel := context.WithCancel(context.Background())
	return &Engine{options: o, fanout: f, life: life, cancel: cancel, generation: 1, refs: make(map[string]int), remote: make(map[string]bool), provisional: make(map[string]bool), clients: make(map[*Client]bool), subjects: make(map[string]int), health: stream.Health{State: stream.HealthStarting}, notifications: make(chan stream.Health, 1), commands: make(chan command), reconcileWake: make(chan struct{}, 1), joined: make(chan struct{})}, nil
}

// Start establishes an initial empty session asynchronously and starts the one
// registry/health/recovery ownership tree.
func (e *Engine) Start(parent context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return broadcast.ErrClosed
	}
	if e.started {
		return stream.ErrStarted
	}
	if err := parent.Err(); err != nil {
		return err
	}
	e.started = true
	e.parentDone = make(chan struct{})
	e.parentStop = context.AfterFunc(parent, func() { defer close(e.parentDone); e.stop() })
	e.background.Add(3)
	go e.registry()
	go e.healthWorker()
	go e.supervise()
	e.healthLocked(stream.Health{State: stream.HealthStarting})
	return nil
}

func (e *Engine) begin() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return broadcast.ErrClosed
	}
	e.ops.Add(1)
	return nil
}

func (e *Engine) receive(s *session) {
	defer e.background.Done()
	defer close(s.done)
	defer e.joinSubscription(s.sub)
	for {
		event, err := s.sub.Receive(s.life)
		if err != nil {
			e.invalidate(s, err)
			return
		}
		err = broadcast.ProcessEvent(s.life, e.options.Instrumentation, event, func(ctx context.Context, event broadcast.Event) error {
			raw, err := broadcast.EncodeEvent(event, e.options.MaxEventBytes)
			if err != nil {
				return err
			}
			e.mu.Lock()
			if e.current != s {
				e.mu.Unlock()
				return broadcast.ErrClosed
			}
			clients := make([]*Client, 0, len(e.clients))
			for c := range e.clients {
				clients = append(clients, c)
			}
			e.mu.Unlock()
			for _, c := range clients {
				c.enqueue(s.generation, event.Channel, raw)
			}
			return nil
		})
		if err != nil {
			e.invalidate(s, err)
			return
		}
	}
}

// invalidate atomically fences the session generation before any client wakeup.
func (e *Engine) invalidate(s *session, cause error) {
	e.mu.Lock()
	if e.current != s {
		e.mu.Unlock()
		return
	}
	e.current = nil
	e.generation++
	clear(e.remote)
	clear(e.provisional)
	err, reason := safe(broadcast.ErrUnavailable, cause), "reset"
	if e.closed {
		err = broadcast.ErrClosed
		reason = "closed"
	}
	clients := e.endClientsLocked(err, reason)
	e.healthLocked(stream.Health{State: stream.HealthReconnecting})
	e.mu.Unlock()
	s.cancel()
	for _, c := range clients {
		c.cancel()
	}
}

// endClientsLocked fences terminal priority and clears queues before readiness
// changes become visible. It performs no callback, transport write or join.
func (e *Engine) endClientsLocked(err error, reason string) []*Client {
	clients := make([]*Client, 0, len(e.clients))
	for c := range e.clients {
		c.mu.Lock()
		c.setFailureLocked(err, reason)
		c.registered = false
		c.provisional = nil
		c.mu.Unlock()
		clients = append(clients, c)
	}
	clear(e.clients)
	clear(e.refs)
	return clients
}
