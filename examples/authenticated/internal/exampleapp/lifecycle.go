package exampleapp

import (
	"context"
	"net/http"
	"sync"

	"github.com/go-hypercube/go-hypercube/web"
)

// requests keeps ownership after forced server cancellation. No waiter goroutine
// can claim completion while application callbacks still use the borrowed stores.
type requests struct {
	next     http.Handler
	mu       sync.Mutex
	active   int
	stopping bool
	done     chan struct{}
}

func trackRequests(next http.Handler) *requests {
	return &requests{next: next, done: make(chan struct{})}
}

func (t *requests) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	t.mu.Lock()
	if t.stopping {
		t.mu.Unlock()
		http.Error(w, "Service Unavailable", http.StatusServiceUnavailable)
		return
	}
	t.active++
	t.mu.Unlock()
	defer func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		t.active--
		if t.stopping && t.active == 0 {
			close(t.done)
		}
	}()
	t.next.ServeHTTP(w, r)
}

func (t *requests) stop() <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.stopping {
		t.stopping = true
		if t.active == 0 {
			close(t.done)
		}
	}
	return t.done
}

func (t *requests) join(ctx context.Context) error {
	done := t.stop()
	select {
	case <-done:
		return nil
	default:
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return web.ErrHandlersRunning
	}
}
