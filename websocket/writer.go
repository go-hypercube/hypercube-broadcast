package websocket

import (
	"bufio"
	"net"
	"net/http"
	"sync"
	"time"
)

// upgradeWriter preserves middleware writes while obtaining the actual socket
// through ResponseController. raw remains owned by the handler and permits
// force-close even while SDK Close is waiting for its fixed handshake timeout.
type upgradeWriter struct {
	http.ResponseWriter
	raw    net.Conn
	mu     sync.Mutex
	closed bool
}

func (w *upgradeWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	c, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}
	if err = c.SetDeadline(time.Time{}); err != nil {
		_ = c.Close()
		return nil, nil, err
	}
	w.mu.Lock()
	w.raw = c
	if w.closed {
		_ = c.Close()
	}
	w.mu.Unlock()
	return c, rw, nil
}

// interrupt is safe before, during or after Hijack. A late socket is closed
// before SDK workers can retain it; all raw socket access uses this mutex.
func (w *upgradeWriter) interrupt() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	if w.raw != nil {
		_ = w.raw.Close()
	}
}
