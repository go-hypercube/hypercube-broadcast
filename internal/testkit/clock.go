package testkit

import (
	"sync"
	"time"
)

// Clock owns manually advanced timers. NewTimer's stop function removes pending
// state so tests can prove cancellation without sleeps or leaked timer loops.
type Clock struct {
	mu        sync.Mutex
	now       time.Time
	timers    map[*clockTimer]bool
	Scheduled chan time.Duration
}
type clockTimer struct {
	at   time.Time
	done chan time.Time
}

// NewClock starts at a deliberately non-UTC instant to verify health normalization.
func NewClock() *Clock {
	return &Clock{now: time.Date(2026, 12, 18, 12, 0, 0, 0, time.FixedZone("fixture", 3600)), timers: make(map[*clockTimer]bool), Scheduled: make(chan time.Duration, 64)}
}

// Now returns an immutable clock snapshot.
func (c *Clock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }

// NewTimer returns one bounded timer and an idempotent ownership release.
func (c *Clock) NewTimer(delay time.Duration) (<-chan time.Time, func() bool) {
	c.mu.Lock()
	timer := &clockTimer{at: c.now.Add(delay), done: make(chan time.Time, 1)}
	c.timers[timer] = true
	c.mu.Unlock()
	c.Scheduled <- delay
	return timer.done, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		pending := c.timers[timer]
		delete(c.timers, timer)
		return pending
	}
}

// Advance fires due timers once; no callback runs under the clock lock.
func (c *Clock) Advance(delay time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(delay)
	for timer := range c.timers {
		if !timer.at.After(c.now) {
			delete(c.timers, timer)
			timer.done <- c.now
		}
	}
}

// Pending counts timers whose owners must still stop or consume them.
func (c *Clock) Pending() int { c.mu.Lock(); defer c.mu.Unlock(); return len(c.timers) }
