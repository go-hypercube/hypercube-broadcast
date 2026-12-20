package gateway

import (
	"context"
	"math/rand/v2"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/stream"
)

// timerClock gives each supervisor timer one cancellation and join owner, without
// coupling injected clocks to a runtime or native SDK timer implementation.
type (
	timerClock interface {
		Now() time.Time
		NewTimer(time.Duration) (<-chan time.Time, func() bool)
	}
	wallClock struct{}
)

func (wallClock) Now() time.Time { return time.Now() }
func (wallClock) NewTimer(d time.Duration) (<-chan time.Time, func() bool) {
	timer := time.NewTimer(d)
	return timer.C, timer.Stop
}
func randomInt64(n int64) int64 { return rand.Int64N(n) }

// backoff saturates before doubling; enormous attempts take only the bounded
// number of doublings needed to reach max, without overflowing multiplication.
func backoff(attempt int, minDelay, maxDelay time.Duration, random func(int64) int64) time.Duration {
	cap := minDelay
	for i := 1; i < attempt && cap < maxDelay; i++ {
		if cap > maxDelay/2 {
			cap = maxDelay
		} else {
			cap *= 2
		}
	}
	cap = min(cap, maxDelay)
	half := cap / 2
	jitter := random(int64(half) + 1)
	jitter = max(int64(0), min(jitter, int64(half)))
	return half + time.Duration(jitter)
}

// supervise owns establishment, restoration and retries. It retains blocked
// Open/Close work and joins old resources before creating a replacement. A short
// restoration budget is never retained as the session's Open lifetime.
func (e *Engine) supervise() {
	defer e.background.Done()
	attempt := 0
	for {
		if e.life.Err() != nil {
			return
		}
		life, cancel := context.WithCancel(e.life)
		sub, err := e.fanout.Open(life)
		if err == nil && nilValue(sub) {
			err = broadcast.ErrUnavailable
		}
		if err != nil {
			cancel()
			if !nilValue(sub) {
				e.joinSubscription(sub)
			}
		} else {
			e.mu.Lock()
			if e.closed || e.life.Err() != nil {
				e.mu.Unlock()
				cancel()
				e.joinSubscription(sub)
				return
			}
			s := &session{sub: sub, life: life, cancel: cancel, generation: e.generation, done: make(chan struct{})}
			e.current = s
			e.background.Add(1)
			go e.receive(s)
			e.mu.Unlock()
			ctx, stop := context.WithTimeout(life, e.options.OperationTimeout)
			err = e.request(ctx, command{restore: true})
			stop()
			if err == nil {
				e.mu.Lock()
				if e.current != s || e.closed || s.generation != e.generation {
					err = broadcast.ErrUnavailable
				} else {
					e.healthLocked(stream.Health{State: stream.HealthConnected})
				}
				e.mu.Unlock()
			}
			if err == nil {
				attempt = 0
				select {
				case <-s.done:
				case <-e.life.Done():
					s.cancel()
					<-s.done
					return
				}
			} else {
				e.invalidate(s, err)
				s.cancel()
				<-s.done
			}
		}
		if e.life.Err() != nil {
			return
		}
		if attempt < int(^uint(0)>>1) {
			attempt++
		}
		delay := backoff(attempt, e.options.ReconnectMinDelay, e.options.ReconnectMaxDelay, e.options.random)
		e.mu.Lock()
		e.healthLocked(stream.Health{State: stream.HealthReconnecting, Attempt: attempt, NextRetry: e.options.clock.Now().Add(delay).UTC()})
		e.mu.Unlock()
		if !e.waitRetry(delay) {
			return
		}
		e.mu.Lock()
		e.healthLocked(stream.Health{State: stream.HealthReconnecting, Attempt: attempt})
		e.mu.Unlock()
	}
}

func (e *Engine) waitRetry(delay time.Duration) bool {
	timer, stop := e.options.clock.NewTimer(delay)
	defer stop()
	select {
	case <-e.life.Done():
		return false
	case <-timer:
		return e.life.Err() == nil
	}
}
