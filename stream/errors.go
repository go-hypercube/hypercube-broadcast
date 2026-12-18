package stream

import "errors"

var (
	// ErrUnauthenticated denotes missing/invalid authoritative credentials.
	ErrUnauthenticated = errors.New("broadcast stream: unauthenticated")
	// ErrForbidden denotes explicit origin or channel authorization denial.
	ErrForbidden = errors.New("broadcast stream: forbidden")
	// ErrStarted denotes a second Start on a single-use engine.
	ErrStarted = errors.New("broadcast stream: already started")
	// ErrCapacity denotes exhausted active or provisional resource capacity.
	ErrCapacity = errors.New("broadcast stream: capacity exhausted")
)
