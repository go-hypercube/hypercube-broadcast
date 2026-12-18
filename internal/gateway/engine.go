package gateway

import (
	"context"
	"sync"
	"time"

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
	if nilFanout(f) {
		return nil, broadcast.ErrInvalidOptions
	}
	o, err := normalize(o)
	if err != nil {
		return nil, err
	}
	life, cancel := context.WithCancel(context.Background())
	return &Engine{options: o, fanout: f, life: life, cancel: cancel, generation: 1, refs: make(map[string]int), remote: make(map[string]bool), provisional: make(map[string]bool), clients: make(map[*Client]bool), subjects: make(map[string]int), health: stream.Health{State: stream.HealthStarting}, notifications: make(chan stream.Health, 1), commands: make(chan command), joined: make(chan struct{})}, nil
}

// Start establishes an initial empty session asynchronously and starts the one
// registry/health ownership tree. Recovery scheduling is added in F11.
func (e *Engine) Start(parent context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return broadcast.ErrClosed
	}
	if e.started {
		return stream.ErrStarted
	}
	e.started = true
	e.parentDone = make(chan struct{})
	e.parentStop = context.AfterFunc(parent, func() { defer close(e.parentDone); e.stop() })
	e.background.Add(3)
	go e.registry()
	go e.healthWorker()
	go e.establish()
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

// Health is immediately readable while optional observers are slow.
func (e *Engine) Health() stream.Health { e.mu.Lock(); defer e.mu.Unlock(); return e.health }

// healthLocked queues one coalesced snapshot without invoking application code.
func (e *Engine) healthLocked(h stream.Health) {
	if e.closed && h.State != stream.HealthClosed {
		return
	}
	e.health = h
	select {
	case <-e.notifications:
	default:
	}
	select {
	case e.notifications <- h:
	default:
	}
}

func (e *Engine) healthWorker() {
	defer e.background.Done()
	notify := func(h stream.Health) {
		if e.options.OnHealth == nil {
			return
		}
		ctx, cancel := context.WithTimeout(e.life, e.options.CallbackTimeout)
		defer cancel()
		defer func() { _ = recover() }()
		e.options.OnHealth(ctx, h)
	}
	for {
		select {
		case h := <-e.notifications:
			notify(h)
		case <-e.life.Done():
			select {
			case h := <-e.notifications:
				notify(h)
			default:
			}
			return
		}
	}
}

func (e *Engine) establish() {
	defer e.background.Done()
	life, cancel := context.WithCancel(e.life)
	sub, err := e.fanout.Open(life)
	if err != nil {
		cancel()
		e.mu.Lock()
		e.healthLocked(stream.Health{State: stream.HealthReconnecting})
		e.mu.Unlock()
		return
	}
	e.mu.Lock()
	if e.closed || e.life.Err() != nil {
		e.mu.Unlock()
		cancel()
		e.joinSubscription(sub)
		return
	}
	s := &session{sub: sub, life: life, cancel: cancel, generation: e.generation, done: make(chan struct{})}
	e.current = s
	e.healthLocked(stream.Health{State: stream.HealthConnected})
	e.background.Add(1)
	go e.receive(s)
	e.mu.Unlock()
}

// joinSubscription keeps ownership after individual bounded Close attempts.
func (e *Engine) joinSubscription(s broadcast.Subscription) {
	for {
		ctx, cancel := context.WithTimeout(context.Background(), e.options.ShutdownTimeout)
		err := s.Close(ctx)
		cancel()
		if err == nil {
			return
		}
		timer := time.NewTimer(10 * time.Millisecond)
		<-timer.C
	}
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
		raw, err := broadcast.EncodeEvent(event, e.options.MaxEventBytes)
		if err != nil {
			e.invalidate(s, err)
			return
		}
		e.mu.Lock()
		if e.current != s {
			e.mu.Unlock()
			return
		}
		clients := make([]*Client, 0, len(e.clients))
		for c := range e.clients {
			clients = append(clients, c)
		}
		e.mu.Unlock()
		for _, c := range clients {
			c.enqueue(s.generation, event.Channel, raw)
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
	e.healthLocked(stream.Health{State: stream.HealthReconnecting})
	clients := make([]*Client, 0, len(e.clients))
	for c := range e.clients {
		clients = append(clients, c)
	}
	e.mu.Unlock()
	s.cancel()
	for _, c := range clients {
		c.fail(safe(broadcast.ErrUnavailable, cause), "reset")
	}
}

func (e *Engine) stop() {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	e.closed = true
	e.healthLocked(stream.Health{State: stream.HealthClosed})
	e.cancel()
	clients := make([]*Client, 0, len(e.clients))
	for c := range e.clients {
		clients = append(clients, c)
	}
	e.mu.Unlock()
	for _, c := range clients {
		c.fail(broadcast.ErrClosed, "closed")
	}
	go func() {
		e.ops.Wait()
		e.background.Wait()
		if e.parentStop != nil && !e.parentStop() {
			<-e.parentDone
		}
		close(e.joined)
	}()
}

// Close uses the smaller caller/shutdown budget, retains unfinished ownership,
// and never closes the injected Fanout. Repeated calls join the same cleanup.
func (e *Engine) Close(parent context.Context) error {
	e.stop()
	ctx, cancel := context.WithTimeout(parent, e.options.ShutdownTimeout)
	defer cancel()
	select {
	case <-e.joined:
		return nil
	default:
	}
	select {
	case <-e.joined:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
