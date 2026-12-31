package sse

import (
	"context"
	"errors"
	"net/http"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/gateway"
	"github.com/go-hypercube/hypercube-broadcast/internal/httpgate"
)

func (g *Gateway) serve(w http.ResponseWriter, r *http.Request, c *gateway.Client) {
	// Keep the handler owned until callbacks and deadline hooks REALLY join. An
	// uncooperative collaborator may outlive a Close budget; never release its writer.
	defer func() { _ = c.Close(context.Background()) }()
	writer, err := newStreamWriter(w, r.Context(), g.options.WriteTimeout, time.Now().Add(g.options.MaxConnectionLifetime))
	if err != nil {
		g.failure(w, http.StatusInternalServerError)
		return
	}
	writer.guard = func() error {
		if err := g.life.Err(); err != nil {
			return err
		}
		if c.Termination().Reason != "" {
			return broadcast.ErrUnavailable
		}
		return nil
	}
	c.SetInterrupt(writer.interrupt)
	if _, err = c.Check(r.Context(), nil); err != nil {
		g.precommitFailure(w, c, writer, httpgate.Status(err))
		return
	}
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	if err = writer.write(readyFrame(g.options.RetryInterval)); err != nil {
		if !writer.committed {
			g.precommitFailure(w, c, writer, http.StatusServiceUnavailable)
		}
		return
	}

	nextHeartbeat := time.Now().Add(g.options.HeartbeatInterval)
	nextCheck := time.Now().Add(g.options.RecheckInterval)
	for {
		now := time.Now()
		// Due policy and terminal state have priority even under a full event queue.
		if g.options.Reauthorization != ReauthorizeOnConnect && !now.Before(nextCheck) {
			if _, err = c.Check(r.Context(), nil); err != nil {
				g.terminal(writer, c, err)
				return
			}
			nextCheck = time.Now().Add(g.options.RecheckInterval)
		}
		if !now.Before(nextHeartbeat) {
			if err = writer.write([]byte(": heartbeat\n\n")); err != nil {
				g.terminal(writer, c, err)
				return
			}
			nextHeartbeat = time.Now().Add(g.options.HeartbeatInterval)
		}
		deadline := nextHeartbeat
		if g.options.Reauthorization != ReauthorizeOnConnect && nextCheck.Before(deadline) {
			deadline = nextCheck
		}
		if writer.expires.Before(deadline) {
			deadline = writer.expires
		}
		wait, cancel := context.WithDeadline(r.Context(), deadline)
		e, receiveErr := c.Next(wait)
		cancel()
		if receiveErr != nil {
			if errors.Is(receiveErr, context.DeadlineExceeded) && r.Context().Err() == nil && c.Termination().Reason == "" && time.Now().Before(writer.expires) {
				continue
			}
			g.terminal(writer, c, receiveErr)
			return
		}
		err = broadcast.ProcessEvent(r.Context(), g.options.Instrumentation, e, func(ctx context.Context, e broadcast.Event) (result error) {
			ctx, finish := broadcast.StartOperation(ctx, g.options.Instrumentation, "sse.deliver", "internal")
			defer finish(&result)
			if _, err := c.Check(ctx, &e); err != nil {
				return err
			}
			frame, err := broadcastFrame(e, g.options.MaxEventBytes)
			if err != nil {
				return err
			}
			return writer.write(frame)
		})
		if err != nil {
			g.terminal(writer, c, err)
			return
		}
	}
}

// precommitFailure joins the old interruption hook before restoring a deadline.
// A failed readiness check must not become an empty successful SSE response.
func (g *Gateway) precommitFailure(w http.ResponseWriter, c *gateway.Client, writer *streamWriter, status int) {
	_ = c.Close(context.Background())
	stop := writer.watch(g.life)
	defer stop()
	writer.mu.Lock()
	if g.life.Err() != nil || writer.ctx.Err() != nil {
		writer.mu.Unlock()
		clearStreamHeaders(w)
		w.WriteHeader(status)
		return
	}
	deadline := time.Now().Add(g.options.WriteTimeout)
	if writer.expires.Before(deadline) {
		deadline = writer.expires
	}
	if d, ok := writer.ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if err := writer.controller.SetWriteDeadline(deadline); err != nil {
		writer.mu.Unlock()
		clearStreamHeaders(w)
		w.WriteHeader(status)
		return
	}
	writer.writing = true
	writer.mu.Unlock()
	clearStreamHeaders(w)
	g.failure(w, status)
	writer.mu.Lock()
	writer.writing = false
	if g.life.Err() == nil && writer.ctx.Err() == nil {
		_ = writer.controller.SetWriteDeadline(time.Time{})
	}
	writer.mu.Unlock()
}

// clearStreamHeaders keeps a finite failed admission from looking like SSE.
func clearStreamHeaders(w http.ResponseWriter) {
	w.Header().Del("Content-Type")
	w.Header().Del("Cache-Control")
	w.Header().Del("X-Accel-Buffering")
}

// terminal joins the old interruption hook before one bounded best-effort
// control write. It uses the separate terminal category, never buffered events
// or diagnostic text, and never replaces an already committed HTTP status.
func (g *Gateway) terminal(writer *streamWriter, c *gateway.Client, cause error) {
	_ = c.Close(context.Background())
	_, terminalErr := c.Next(context.Background()) // Close has fixed terminal priority; this cannot wait.
	cause = errors.Join(cause, terminalErr)
	if !writer.usable {
		return
	}
	t := c.Termination()
	kind, reason := "", ""
	switch t.Category {
	case "identity_changed", "unauthenticated", "forbidden":
		kind, reason = "stream.end", t.Category
	case "slow_consumer":
		kind, reason = "stream.reset", "slow_consumer"
	case "unavailable":
		if t.Reason == "policy_failed" || t.Reason == "authentication_failed" {
			kind, reason = "stream.end", "recheck_failed"
		} else {
			kind, reason = "stream.reset", "backend_unavailable"
			switch {
			case errors.Is(cause, broadcast.ErrInvalidEvent) || errors.Is(cause, broadcast.ErrTooLarge):
				reason = "invalid_backend_event"
			case errors.Is(cause, broadcast.ErrSlowConsumer):
				reason = "slow_consumer"
			case errors.Is(cause, broadcast.ErrRejected):
				reason = "subscription_failed"
			}
		}
	}
	if kind != "" {
		stop := writer.watch(g.life)
		defer stop()
		_ = writer.final(g.life, controlFrame(kind, reason))
	}
}
