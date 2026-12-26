package websocket

import (
	"bufio"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sdk "github.com/coder/websocket"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
)

func TestPingPongAndIdleDisconnect(t *testing.T) {
	o := policies()
	o.HeartbeatInterval = 100 * time.Millisecond
	o.PongTimeout = 50 * time.Millisecond
	o.CloseTimeout = 20 * time.Millisecond
	g := running(t, testkit.NewFanout(), o)
	returned := make(chan struct{}, 2)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { g.ServeHTTP(w, r); returned <- struct{}{} }))
	defer s.Close()
	c := connect(t, s.URL, nil)
	frame(t, c)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	readDone := make(chan struct{})
	go func() { _, _, _ = c.Read(ctx); close(readDone) }()
	if err := c.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	_ = c.CloseNow()
	<-readDone
	select {
	case <-returned:
	case <-ctx.Done():
		t.Fatal("first socket retained")
	}
	idle := connect(t, s.URL, nil)
	frame(t, idle)
	// No client reader remains to answer server pings. The handler must exit
	// on the configured pong deadline while the peer itself remains open.
	select {
	case <-returned:
	case <-ctx.Done():
		t.Fatal("idle peer survived missing pong")
	}
}

func TestInheritedHTTPDeadlinesCleared(t *testing.T) {
	o := policies()
	o.HeartbeatInterval = time.Second
	o.PongTimeout = 100 * time.Millisecond
	f := testkit.NewFanout()
	g := running(t, f, o)
	deadlineExpired := make(chan struct{})
	s := httptest.NewUnstartedServer(g)
	s.Config.ReadTimeout = 20 * time.Millisecond
	s.Config.WriteTimeout = 20 * time.Millisecond
	// Use the server's connection state as the actual handshake barrier and an
	// explicit timer only to verify survival beyond the inherited HTTP deadline.
	s.Start()
	defer s.Close()
	c := connect(t, s.URL+"?channel=room.1", nil)
	frame(t, c)
	timer := time.AfterFunc(60*time.Millisecond, func() { close(deadlineExpired) })
	defer timer.Stop()
	<-deadlineExpired
	if err := f.Publish(t.Context(), wireEvent("room.1")); err != nil {
		t.Fatal(err)
	}
	if string(frame(t, c)["type"]) != `"broadcast"` {
		t.Fatal("socket retained HTTP deadline")
	}
}

func wireEvent(channel string) broadcast.Event {
	return broadcast.Event{ID: "event-1", Channel: channel, Name: "changed", Time: time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC), Data: []byte(`null`)}
}

// stalledConn blocks only application frame writes after the HTTP handshake.
// Closing it interrupts the barrier just as a blocked network write must unblock.
type stalledConn struct {
	passWrites int32
	writes     atomic.Int32
	net.Conn
	entered     chan struct{}
	closed      chan struct{}
	once        sync.Once
	enteredOnce sync.Once
}

func (c *stalledConn) Write(p []byte) (int, error) {
	if c.writes.Add(1) <= c.passWrites {
		return c.Conn.Write(p)
	}
	c.enteredOnce.Do(func() { close(c.entered) })
	<-c.closed
	return 0, net.ErrClosed
}
func (c *stalledConn) Close() error { c.once.Do(func() { close(c.closed) }); return c.Conn.Close() }

type stalledWriter struct {
	passWrites int32
	http.ResponseWriter
	entered chan struct{}
	closed  chan struct{}
}

func (w *stalledWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	c, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}
	wrapped := &stalledConn{passWrites: w.passWrites, Conn: c, entered: w.entered, closed: w.closed}
	rw.Writer.Reset(wrapped)
	return wrapped, rw, nil
}

func TestBlockedSocketWrite(t *testing.T) {
	o := policies()
	o.WriteTimeout = 30 * time.Millisecond
	o.CloseTimeout = 20 * time.Millisecond
	g := running(t, testkit.NewFanout(), o)
	entered, closed := make(chan struct{}), make(chan struct{})
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.ServeHTTP(&stalledWriter{ResponseWriter: w, entered: entered, closed: closed}, r)
	}))
	defer s.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	result := make(chan struct{})
	go func() {
		c, _, _ := sdk.Dial(ctx, "ws"+strings.TrimPrefix(s.URL, "http"), &sdk.DialOptions{Subprotocols: []string{subprotocol}})
		if c != nil {
			<-closed
			_ = c.CloseNow()
		}
		close(result)
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("write not reached")
	}
	if err := g.Close(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-closed:
	case <-ctx.Done():
		t.Fatal("blocked writer retained socket")
	}
	<-result
}

func TestBoundedCloseHandshake(t *testing.T) {
	o := policies()
	o.CloseTimeout = 20 * time.Millisecond
	g := running(t, testkit.NewFanout(), o)
	s := httptest.NewServer(g)
	defer s.Close()
	c := connect(t, s.URL, nil)
	frame(t, c)
	// Keep the client open without a reader: it cannot acknowledge Close.
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	started := time.Now()
	if err := g.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if time.Since(started) > 500*time.Millisecond {
		t.Fatal("SDK close exceeded adapter budget")
	}
}

func TestNoWorkerAfterHandlerReturn(t *testing.T) {
	o := policies()
	o.CloseTimeout = 20 * time.Millisecond
	g := running(t, testkit.NewFanout(), o)
	returned := make(chan struct{})
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { defer close(returned); g.ServeHTTP(w, r) }))
	defer s.Close()
	c := connect(t, s.URL, nil)
	frame(t, c)
	_ = c.CloseNow()
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("handler retained reader/heartbeat")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := g.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
