package websocket

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// callbackContext links action work to socket, connection, gateway and operation
// budgets. Its small cancellation hook is always joined by the caller.
func (c *connection) callbackContext(limit time.Duration) (context.Context, func()) {
	ctx, cancel := context.WithTimeout(c.application, limit)
	done := make(chan struct{})
	stop := context.AfterFunc(c.client.Context(), func() { defer close(done); cancel() })
	if c.client.Context().Err() != nil {
		cancel()
	}
	return ctx, func() {
		if !stop() {
			<-done
		}
		cancel()
	}
}

func guarded(fn func() error) (err error, panicked bool) {
	defer func() {
		if recover() != nil {
			err = errCallbackPanic
			panicked = true
		}
	}()
	return fn(), false
}

var errCallbackPanic = errors.New("broadcast websocket: callback panic")

// request executes at most once on this connection's coordinator. An ordinary
// handler error may follow a commit; only explicit safe rejections say otherwise.
func (c *connection) request(cmd command) bool {
	batch, stopBatch := c.callbackContext(c.gateway.options.CallbackTimeout)
	identity, err := c.client.AuthenticateCommand(batch)
	if err != nil {
		stopBatch()
		c.terminal()
		return false
	}
	request := Request{ID: cmd.ID, Action: cmd.Action, Data: cmd.Data}
	if c.gateway.options.Handler == nil {
		stopBatch()
		return c.write(c.ctx, encodeError(cmd.ID, ErrUnknownAction, c.gateway.options.MaxResultBytes)) == nil
	}
	err, panicked := guarded(func() error { return c.gateway.options.AuthorizeMessage(batch, identity, request) })
	expired := batch.Err()
	stopBatch()
	if err != nil || expired != nil || panicked {
		if expired == nil && !panicked && errors.Is(err, ErrForbidden) && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, broadcast.ErrUnavailable) {
			return c.write(c.ctx, encodeError(cmd.ID, &ClientError{Code: "forbidden", Message: "Action is forbidden"}, c.gateway.options.MaxResultBytes)) == nil
		}
		c.close(1011, "authorization_failed")
		return false
	}
	handlerCtx, stopHandler := c.callbackContext(c.gateway.options.MessageTimeout)
	var result json.RawMessage
	err, panicked = guarded(func() error {
		var handlerErr error
		result, handlerErr = c.gateway.options.Handler.Handle(handlerCtx, identity, request)
		return handlerErr
	})
	expired = handlerCtx.Err()
	stopHandler()
	select {
	case <-c.violation:
		return false
	default:
	}
	if c.ctx.Err() != nil || c.client.Context().Err() != nil {
		return false
	}
	terminal := panicked || expired != nil
	var frame []byte
	if expired != nil {
		frame = encodeUnknown(cmd.ID, "request_timeout", "Request outcome is unknown", c.gateway.options.MaxResultBytes)
	} else if err != nil {
		frame = encodeError(cmd.ID, err, c.gateway.options.MaxResultBytes)
	} else {
		frame, err = encodeResult(cmd.ID, result, c.gateway.options.MaxResultBytes)
		if err != nil {
			frame = encodeUnknown(cmd.ID, "request_failed", "Request outcome is unknown", c.gateway.options.MaxResultBytes)
			terminal = true
		}
	}
	if frame == nil || c.write(c.ctx, frame) != nil {
		return false
	}
	if terminal {
		c.close(1011, "handler_failed")
		return false
	}
	return true
}
