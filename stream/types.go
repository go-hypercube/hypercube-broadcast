// Package stream defines trusted identity and policy types shared by optional
// broadcasting transports. It contains no HTTP framing or gateway implementation.
package stream

import (
	"context"
	"net/http"
	"time"
)

// Identity is a trusted authenticated subject and an immutable application
// snapshot. Value is never serialized by the broadcasting runtime.
type Identity struct {
	Subject string
	Value   any
}

// AuthenticateFunc reloads current application identity from the original request.
type (
	AuthenticateFunc func(context.Context, *http.Request) (Identity, error)
	// AuthorizeFunc checks current permission for one exact logical channel.
	AuthorizeFunc func(context.Context, Identity, string) error
	// ReauthorizationMode selects when delivery policy must be refreshed.
	ReauthorizationMode string
)

const (
	ReauthorizeOnConnect  ReauthorizationMode = "on_connect"
	ReauthorizePeriodic   ReauthorizationMode = "periodic"
	ReauthorizeEveryEvent ReauthorizationMode = "every_event"
)

// HealthState describes the current backend session, without a delivery guarantee.
type HealthState string

const (
	HealthStarting     HealthState = "starting"
	HealthConnected    HealthState = "connected"
	HealthReconnecting HealthState = "reconnecting"
	HealthClosed       HealthState = "closed"
)

// Health is an immutable backend readiness/backoff snapshot.
type Health struct {
	State     HealthState
	Attempt   int
	NextRetry time.Time
}
