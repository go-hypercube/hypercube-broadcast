package sse

import (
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
	// ErrUnsupportedWriter identifies a writer lacking flush/write deadlines.
	ErrUnsupportedWriter = errors.New("broadcast sse: unsupported writer")
)
