package websocket

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/go-hypercube/hypercube-broadcast/stream"
)

// Shared policy types are aliases so adapters use the same identity and checks.
type (
	Identity            = stream.Identity
	AuthenticateFunc    = stream.AuthenticateFunc
	AuthorizeFunc       = stream.AuthorizeFunc
	ReauthorizationMode = stream.ReauthorizationMode
	HealthState         = stream.HealthState
	Health              = stream.Health
)

const (
	ReauthorizeOnConnect  = stream.ReauthorizeOnConnect
	ReauthorizePeriodic   = stream.ReauthorizePeriodic
	ReauthorizeEveryEvent = stream.ReauthorizeEveryEvent
	HealthStarting        = stream.HealthStarting
	HealthConnected       = stream.HealthConnected
	HealthReconnecting    = stream.HealthReconnecting
	HealthClosed          = stream.HealthClosed
)

var (
	ErrUnauthenticated = stream.ErrUnauthenticated
	ErrForbidden       = stream.ErrForbidden
	ErrStarted         = stream.ErrStarted
	ErrCapacity        = stream.ErrCapacity
	// ErrUnsupportedWriter identifies a writer lacking HTTP/1.1 upgrade capability.
	ErrUnsupportedWriter = errors.New("broadcast websocket: unsupported writer")
)

// Request is one application command. Data belongs to this invocation; take a
// copy before retaining it. IDs sequence commands only within one connection.
type Request struct {
	ID     string          `json:"id"`
	Action string          `json:"action"`
	Data   json.RawMessage `json:"data"`
}

// AuthorizeMessageFunc authorizes actions independently of channel membership.
type (
	AuthorizeMessageFunc func(context.Context, Identity, Request) error
	// MessageHandler executes one command under its context, concurrently across
	// connections. Returned JSON transfers ownership to the adapter.
	MessageHandler interface {
		Handle(context.Context, Identity, Request) (json.RawMessage, error)
	}
	// MessageHandlerFunc adapts an application function to MessageHandler.
	MessageHandlerFunc func(context.Context, Identity, Request) (json.RawMessage, error)
)

// Handle executes the application function.
func (f MessageHandlerFunc) Handle(ctx context.Context, id Identity, r Request) (json.RawMessage, error) {
	return f(ctx, id, r)
}
