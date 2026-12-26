package websocket

import (
	"context"
	"encoding/base64"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-hypercube/hypercube-broadcast/internal/httpgate"
)

func hasToken(h http.Header, key, want string) bool {
	for _, line := range h.Values(key) {
		for _, token := range strings.Split(line, ",") {
			if strings.EqualFold(strings.TrimSpace(token), want) {
				return true
			}
		}
	}
	return false
}

func validUpgrade(r *http.Request) bool {
	if r.ProtoMajor != 1 || r.ProtoMinor < 1 || !hasToken(r.Header, "Connection", "upgrade") || !hasToken(r.Header, "Upgrade", "websocket") || r.Header.Get("Sec-WebSocket-Version") != "13" {
		return false
	}
	offered := false
	for _, line := range r.Header.Values("Sec-WebSocket-Protocol") {
		for _, v := range strings.Split(line, ",") {
			if strings.TrimSpace(v) == subprotocol {
				offered = true
			}
		}
	}
	key, err := base64.StdEncoding.DecodeString(r.Header.Get("Sec-WebSocket-Key"))
	return offered && err == nil && len(key) == 16
}

func canHijack(w http.ResponseWriter) bool {
	// ResponseController has no capability probe without performing a hijack.
	// Walk the same Unwrap chain, using it only for capability, not output.
	for i := 0; i < 64; i++ {
		switch v := w.(type) {
		case http.Hijacker:
			return true
		case interface{ Unwrap() http.ResponseWriter }:
			w = v.Unwrap()
		default:
			return false
		}
	}
	return false
}

// ServeHTTP owns the full admitted connection; it returns only after all socket
// workers, deadline hooks, and application callbacks have joined.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	hasBody := r.ContentLength != 0 || len(r.TransferEncoding) != 0
	if hasBody && r.ProtoMajor == 1 {
		w.Header().Set("Connection", "close")
		_ = http.NewResponseController(w).SetReadDeadline(time.Now())
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		g.failure(w, 405)
		return
	}
	if hasBody {
		g.failure(w, 400)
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
	channels, err := httpgate.Channels(r, httpgate.Limits{AllowEmpty: true, MaxURLBytes: g.options.MaxURLBytes, MaxChannels: g.options.MaxChannelsPerConnection})
	if err != nil {
		g.failure(w, httpgate.Status(err))
		return
	}
	handshake, cancel := context.WithTimeout(r.Context(), g.options.HandshakeTimeout)
	defer cancel()
	if r.Method == http.MethodHead {
		if err = g.engine.Probe(handshake, r, channels); err != nil {
			g.failure(w, httpgate.Status(err))
			return
		}
		w.WriteHeader(204)
		return
	}
	if !validUpgrade(r) {
		w.Header().Set("Upgrade", "websocket")
		w.Header().Set("Sec-WebSocket-Protocol", subprotocol)
		g.failure(w, 426)
		return
	}
	if !canHijack(w) {
		g.failure(w, 500)
		return
	}
	client, release, err := g.engine.AdmitHeld(handshake, r, channels)
	if err != nil {
		g.failure(w, httpgate.Status(err))
		return
	}
	defer release()
	defer func() { _ = client.Close(context.Background()) }()
	g.serve(handshake, w, r, client, channels)
}

func (g *Gateway) failure(w http.ResponseWriter, status int) {
	if status == 503 {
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
