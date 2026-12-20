package gateway

// SetInterrupt installs one idempotent transport interruption hook. Termination
// racing installation invokes it synchronously outside state locks. If cleanup
// has already joined, that synchronous invocation belongs to this caller; no new
// background callback can outlive a completed Close.
func (c *Client) SetInterrupt(fn func()) {
	if fn == nil {
		return
	}
	c.mu.Lock()
	if c.interruptInstalled {
		c.mu.Unlock()
		return
	}
	c.interruptInstalled = true
	c.interrupt = fn
	var run func()
	var done chan struct{}
	if c.finished || c.terminal != nil || c.life.Err() != nil {
		run, done = c.captureInterruptLocked()
	}
	c.mu.Unlock()
	if run != nil {
		c.invokeInterrupt(run, done)
	}
}

func (c *Client) captureInterruptLocked() (func(), chan struct{}) {
	if !c.interruptInstalled || c.interruptStarted {
		return nil, nil
	}
	c.interruptStarted = true
	c.interruptDone = make(chan struct{})
	return c.interrupt, c.interruptDone
}

func (c *Client) runInterrupt() {
	c.mu.Lock()
	fn, done := c.captureInterruptLocked()
	c.mu.Unlock()
	if fn != nil {
		c.invokeInterrupt(fn, done)
	}
}

func (c *Client) invokeInterrupt(fn func(), done chan struct{}) {
	defer func() {
		_ = recover() // Termination already has priority; a transport hook cannot panic its owner.
		c.mu.Lock()
		c.interrupt = nil
		close(done)
		c.mu.Unlock()
	}()
	fn()
}

// complete admits no late background work: finalization and hook installation
// linearize under mu. Hooks already registered are joined without holding locks.
func (c *Client) complete() {
	for {
		c.engine.mu.Lock()
		c.mu.Lock()
		done := c.interruptDone
		if done != nil {
			select {
			case <-done:
			default:
				c.mu.Unlock()
				c.engine.mu.Unlock()
				<-done
				continue
			}
		}
		c.reservation.releaseLocked()
		c.finished = true
		close(c.joined)
		c.mu.Unlock()
		c.engine.mu.Unlock()
		return
	}
}
