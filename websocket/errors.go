package websocket

import (
	"errors"
	"strconv"
	"unicode/utf8"
)

var (
	// ErrInvalidMessage identifies malformed or out-of-sequence commands.
	ErrInvalidMessage = errors.New("broadcast websocket: invalid message")
	// ErrRateLimited identifies excess inbound work.
	ErrRateLimited = errors.New("broadcast websocket: rate limited")
	// ErrUnknownAction is a no-effect application rejection.
	ErrUnknownAction = errors.New("broadcast websocket: unknown action")
)

// ClientError contains application-approved public rejection text. Returning it
// promises that no action committed. Ordinary errors mean an unknown outcome.
type ClientError struct{ Code, Message string }

// Error returns only validated public text, never malformed application fields.
func (e *ClientError) Error() string {
	if !validClientError(e) {
		return "broadcast websocket: request failed"
	}
	return e.Code + ": " + strconv.Quote(e.Message)
}

func validClientError(e *ClientError) bool {
	if e == nil || len(e.Code) == 0 || len(e.Code) > 64 || len(e.Message) > 256 || !utf8.ValidString(e.Message) {
		return false
	}
	for i, b := range []byte(e.Code) {
		allowed := b >= 'a' && b <= 'z' || i > 0 && (b >= '0' && b <= '9' || b == '_')
		if !allowed {
			return false
		}
	}
	return true
}
