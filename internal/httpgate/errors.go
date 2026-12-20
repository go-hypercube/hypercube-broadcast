// Package httpgate provides finite request validation shared by optional stream
// transports. It writes no response bodies and exposes no backend diagnostics.
package httpgate

import (
	"context"
	"errors"
	"net/http"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/stream"
)

type requestError struct {
	status int
	cause  error
}

func (e *requestError) Error() string { return "broadcast stream: invalid request" }
func (e *requestError) Unwrap() error { return e.cause }

// Status maps finite failures to fixed transport status categories. Capacity and
// operational failures use503; applications must not print the underlying error.
func Status(err error) int {
	if err == nil {
		return 0
	}
	// Operational failure is authoritative; retained request/denial causes are
	// diagnostics, not permission to turn a failed callback into a client error.
	if errors.Is(err, broadcast.ErrUnavailable) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return http.StatusServiceUnavailable
	}
	var request *requestError
	if errors.As(err, &request) {
		return request.status
	}
	if errors.Is(err, stream.ErrUnauthenticated) {
		return http.StatusUnauthorized
	}
	if errors.Is(err, stream.ErrForbidden) {
		return http.StatusForbidden
	}
	if errors.Is(err, broadcast.ErrInvalidEvent) {
		return http.StatusBadRequest
	}
	return http.StatusServiceUnavailable
}
