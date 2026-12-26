package sse

import (
	"net/http"
	"strconv"
	"time"

	"github.com/go-hypercube/hypercube-broadcast/internal/httpgate"
)

// ServeHTTP admits immutable exact-channel GET streams and finite HEAD probes.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	hasBody := r.ContentLength != 0 || len(r.TransferEncoding) != 0
	if hasBody && r.ProtoMajor == 1 {
		// net/http otherwise drains unread bodies during response finalization.
		// A peer withholding body bytes must not block admission or shutdown.
		w.Header().Set("Connection", "close")
		_ = http.NewResponseController(w).SetReadDeadline(time.Now())
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if hasBody {
		g.failure(w, http.StatusBadRequest)
		return
	}
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		g.failure(w, 503)
		return
	}
	g.handlers.Add(1)
	g.mu.Unlock()
	defer g.handlers.Done()
	channels, err := httpgate.Channels(r, httpgate.Limits{MaxURLBytes: g.options.MaxURLBytes, MaxChannels: g.options.MaxChannelsPerConnection})
	if err != nil {
		g.failure(w, httpgate.Status(err))
		return
	}
	if r.Method == http.MethodHead {
		if err = g.engine.Probe(r.Context(), r, channels); err != nil {
			g.failure(w, httpgate.Status(err))
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	client, release, err := g.engine.AdmitHeld(r.Context(), r, channels)
	if err != nil {
		g.failure(w, httpgate.Status(err))
		return
	}
	defer release()
	g.serve(w, r, client)
}

func (g *Gateway) failure(w http.ResponseWriter, status int) {
	if status == http.StatusServiceUnavailable {
		delay := g.options.RetryInterval
		if next := g.Health().NextRetry; !next.IsZero() {
			delay = time.Until(next)
		}
		seconds := delay / time.Second
		if delay%time.Second > 0 {
			seconds++
		}
		if seconds < 1 {
			seconds = 1
		}
		w.Header().Set("Retry-After", strconv.FormatInt(int64(seconds), 10))
	}
	http.Error(w, http.StatusText(status), status)
}
