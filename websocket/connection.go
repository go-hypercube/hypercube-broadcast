package websocket

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	sdk "github.com/coder/websocket"
	"github.com/go-hypercube/hypercube-broadcast/internal/gateway"
)

// connection has one reader, coordinator and heartbeat. The terminal timer can
// interrupt the socket even when a callback ignores cancellation. The handler
// joins that timer and both workers before releasing shared dependencies.
type connection struct {
	awaitingPong      bool
	rate              *rateBucket
	violation         chan struct{}
	inboundBytes      int
	application       context.Context
	cancelApplication context.CancelFunc
	terminalSent      bool
	closeSent         bool
	channels          []string
	gateway           *Gateway
	client            *gateway.Client
	socket            *sdk.Conn
	writer            *upgradeWriter
	ctx               context.Context
	cancel            context.CancelFunc
	workers           sync.WaitGroup
	inbound           chan command
	readFailure       chan struct{}
	mu                sync.Mutex
	failure           sdk.StatusCode
	terminalTimer     *time.Timer
	timerDone         chan struct{}
}

func (g *Gateway) serve(handshake context.Context, w http.ResponseWriter, r *http.Request, client *gateway.Client, channels []string) {
	adapter := &upgradeWriter{ResponseWriter: w}
	if deadline, ok := handshake.Deadline(); ok {
		_ = http.NewResponseController(w).SetWriteDeadline(deadline)
	}
	// The handshake hook is joined before HTTP writer ownership can end.
	hookDone := make(chan struct{})
	stop := context.AfterFunc(handshake, func() { defer close(hookDone); adapter.interrupt() })
	var c *connection
	bucket := newRateBucket(g.options.InboundMessagesPerSecond, g.options.InboundBurst)
	socket, err := sdk.Accept(adapter, r, &sdk.AcceptOptions{OnPingReceived: func(_ context.Context, _ []byte) bool {
		if !bucket.allow(time.Now()) {
			if c != nil {
				c.failInbound(sdk.StatusPolicyViolation)
			}
			return false
		}
		return true
	}, OnPongReceived: func(_ context.Context, _ []byte) {
		c.mu.Lock()
		expected := c.awaitingPong
		c.awaitingPong = false
		c.mu.Unlock()
		if !expected && !bucket.allow(time.Now()) {
			c.failInbound(sdk.StatusPolicyViolation)
		}
	}, Subprotocols: []string{subprotocol}, InsecureSkipVerify: true, CompressionMode: sdk.CompressionDisabled})
	// Origin policy was already authoritatively checked by Engine admission.
	if !stop() {
		<-hookDone
	}
	if err != nil {
		return
	}
	defer func() { adapter.interrupt(); _ = socket.CloseNow() }()
	if handshake.Err() != nil || client.Termination().Reason != "" {
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	c = &connection{violation: make(chan struct{}), rate: bucket, channels: append([]string{}, channels...), gateway: g, client: client, socket: socket, writer: adapter, ctx: ctx, cancel: cancel, inbound: make(chan command, g.options.InboundBufferMessages), readFailure: make(chan struct{})}
	c.application, c.cancelApplication = context.WithCancel(ctx)
	defer c.cancelApplication()
	client.SetInterrupt(c.interrupt)
	defer c.join()
	socket.SetReadLimit(int64(g.options.MaxMessageBytes))
	if _, err = client.Check(handshake, nil); err != nil {
		return
	}
	ready, _ := json.Marshal(struct {
		Type     string   `json:"type"`
		Version  int      `json:"version"`
		Replay   bool     `json:"replay"`
		Retry    int64    `json:"retryMs"`
		Channels []string `json:"channels"`
	}{"stream.ready", 1, false, g.options.RetryInterval.Milliseconds(), channels})
	if err = c.write(handshake, ready); err != nil {
		return
	}
	c.workers.Add(2)
	go c.read()
	go c.heartbeat()
	c.coordinate()
	c.mu.Lock()
	code := c.failure
	c.mu.Unlock()
	if code != 0 {
		c.close(code, "invalid_message")
	} else if client.Termination().Reason != "" {
		c.terminal()
	}
}

func (c *connection) write(parent context.Context, data []byte) error {
	if len(data) == 0 {
		return ErrInvalidMessage
	}
	ctx, cancel := context.WithTimeout(parent, c.gateway.options.WriteTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	return c.socket.Write(ctx, sdk.MessageText, data)
}

func (c *connection) interrupt() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.terminalTimer == nil {
		c.timerDone = make(chan struct{})
		c.terminalTimer = time.AfterFunc(c.gateway.options.CloseTimeout, func() { defer close(c.timerDone); c.writer.interrupt() })
	}
}

func (c *connection) join() {
	c.cancel()
	c.writer.interrupt()
	_ = c.socket.CloseNow()
	c.workers.Wait()
	_ = c.client.Close(context.Background())
	c.mu.Lock()
	timer, done := c.terminalTimer, c.timerDone
	c.mu.Unlock()
	if timer != nil && !timer.Stop() {
		<-done
	}
}

func (c *connection) close(code sdk.StatusCode, reason string) {
	if c.closeSent {
		return
	}
	c.closeSent = true
	c.interrupt() // force-close caps SDK's longer internal handshake.
	_ = c.socket.Close(code, reason)
}

func (c *connection) terminal() {
	c.mu.Lock()
	violation := c.failure
	c.mu.Unlock()
	if violation != 0 {
		c.close(violation, "invalid_message")
		return
	}
	if c.terminalSent {
		return
	}
	c.terminalSent = true
	t := c.client.Termination()
	kind, reason, code := "stream.end", "shutdown", sdk.StatusGoingAway
	switch t.Category {
	case "unauthenticated", "identity_changed":
		reason = t.Category
		code = 4401
	case "forbidden":
		reason = "forbidden"
		code = 4403
	case "unavailable":
		kind, reason, code = "stream.reset", "backend_unavailable", sdk.StatusServiceRestart
		if t.Reason == "policy_failed" || t.Reason == "authentication_failed" {
			kind, reason, code = "stream.end", "recheck_failed", sdk.StatusTryAgainLater
		}
	case "slow_consumer":
		kind, reason, code = "stream.reset", "slow_consumer", sdk.StatusTryAgainLater
	default:
		if t.Reason == "expired" && c.gateway.life.Err() == nil {
			kind, reason, code = "stream.reset", "lifetime", sdk.StatusServiceRestart
		}
	}
	raw, _ := json.Marshal(struct {
		Type   string `json:"type"`
		Reason string `json:"reason"`
	}{kind, reason})
	ctx, cancel := context.WithTimeout(context.Background(), c.gateway.options.CloseTimeout)
	defer cancel()
	_ = c.write(ctx, raw)
	c.close(code, reason)
}
