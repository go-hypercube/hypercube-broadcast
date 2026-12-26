package sse

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"
)

// streamWriter has one coordinator. The sole concurrent interruption hook only
// changes deadlines. mu serializes deadline changes, never blocking Write/Flush.
type streamWriter struct {
	response    http.ResponseWriter
	controller  *http.ResponseController
	ctx         context.Context
	timeout     time.Duration
	expires     time.Time
	mu          sync.Mutex
	interrupted bool
	writing     bool
	committed   bool         // accessed only by the synchronous coordinator.
	guard       func() error // guard fences terminal session state after deadline setup.
	usable      bool         // a failed network operation suppresses further terminal writes.
}

func newStreamWriter(w http.ResponseWriter, ctx context.Context, timeout time.Duration, expires time.Time) (*streamWriter, error) {
	// Flush cannot be probed by calling it: doing so would commit headers before
	// admission. Walk the same capability chain as ResponseController, finitely.
	current := w
	flush, deadline := false, false
	for range 64 {
		switch current.(type) {
		case interface{ FlushError() error }, http.Flusher:
			flush = true
		}
		if _, ok := current.(interface{ SetWriteDeadline(time.Time) error }); ok {
			deadline = true
		}
		if flush && deadline {
			break
		}
		u, ok := current.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			break
		}
		current = u.Unwrap()
		if current == nil {
			break
		}
	}
	if !flush || !deadline {
		return nil, errors.Join(ErrUnsupportedWriter, http.ErrNotSupported)
	}
	controller := http.NewResponseController(w)
	if err := controller.SetWriteDeadline(time.Time{}); err != nil {
		return nil, errors.Join(ErrUnsupportedWriter, err)
	}
	return &streamWriter{response: w, controller: controller, ctx: ctx, timeout: timeout, expires: expires, usable: true}, nil
}

func (w *streamWriter) interrupt() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.interrupted = true
	if w.writing {
		_ = w.controller.SetWriteDeadline(time.Now())
	}
}

func (w *streamWriter) write(frame []byte) error { return w.operation(w.ctx, frame, false) }

// final may restore a deadline only AFTER the client has joined its interrupt
// hook. It is one best-effort attempt, never a retry of an application event.
func (w *streamWriter) final(ctx context.Context, frame []byte) error {
	return w.operation(ctx, frame, true)
}

func (w *streamWriter) operation(ctx context.Context, frame []byte, final bool) error {
	w.mu.Lock()
	if err := w.ctx.Err(); err != nil {
		w.mu.Unlock()
		return err
	}
	if err := ctx.Err(); err != nil {
		w.mu.Unlock()
		return err
	}
	if w.interrupted && !final {
		w.mu.Unlock()
		return context.Canceled
	}
	deadline := time.Now().Add(w.timeout)
	if w.expires.Before(deadline) {
		deadline = w.expires
	}
	if d, ok := w.ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if err := w.controller.SetWriteDeadline(deadline); err != nil {
		w.usable = false
		w.mu.Unlock()
		return err
	}
	if !final && w.guard != nil {
		if err := w.guard(); err != nil {
			w.mu.Unlock()
			return err
		}
	}
	w.writing = true
	w.mu.Unlock()
	w.committed = true
	n, err := w.response.Write(frame)
	if err == nil && n != len(frame) {
		err = io.ErrShortWrite
	}
	if err == nil {
		err = w.controller.Flush()
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.writing = false
	if !w.interrupted || final {
		err = errors.Join(err, w.controller.SetWriteDeadline(time.Time{}))
	}
	if err != nil {
		w.usable = false
	}
	return err
}

// watch owns the new cancellation phase after the client's original interrupt
// has joined. Both application shutdown and request cancellation can interrupt
// a terminal/precommit response, and every callback joins before handler return.
func (w *streamWriter) watch(life context.Context) func() {
	type hook struct {
		stop func() bool
		done chan struct{}
	}
	hooks := make([]hook, 0, 2)
	for _, ctx := range []context.Context{life, w.ctx} {
		done := make(chan struct{})
		stop := context.AfterFunc(ctx, func() { defer close(done); defer func() { _ = recover() }(); w.interrupt() })
		hooks = append(hooks, hook{stop, done})
	}
	return func() {
		for _, hook := range hooks {
			if !hook.stop() {
				<-hook.done
			}
		}
	}
}
