package websocket

import (
	"bufio"
	"net"
	"net/http"
	"time"
)

// upgradeWriter preserves middleware writes while obtaining the actual socket
// through ResponseController. raw remains owned by the handler and permits
// force-close even while SDK Close is waiting for its fixed handshake timeout.
type upgradeWriter struct {
	http.ResponseWriter
	raw net.Conn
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
	w.raw = c
	return c, rw, nil
}
