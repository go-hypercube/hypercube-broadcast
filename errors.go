package broadcast

import "errors"

var (
	// ErrInvalidOptions means configuration or a required collaborator is invalid.
	ErrInvalidOptions = errors.New("broadcast: invalid options")
	// ErrInvalidEvent means an envelope or exact channel is invalid.
	ErrInvalidEvent = errors.New("broadcast: invalid event")
	// ErrTooLarge means the full serialized event exceeds its byte limit.
	ErrTooLarge = errors.New("broadcast: event too large")
	// ErrClosed means the owner no longer admits operations.
	ErrClosed = errors.New("broadcast: closed")
	// ErrUnavailable means the backend connection is unavailable.
	ErrUnavailable = errors.New("broadcast: unavailable")
	// ErrRejected means a backend definitively rejected the operation.
	ErrRejected = errors.New("broadcast: rejected")
	// ErrSlowConsumer means a bounded queue overflowed; the session terminates.
	ErrSlowConsumer = errors.New("broadcast: slow consumer")
	// ErrSubmissionUncertain means submission may have begun without an observed
	// definitive response. Retrying may duplicate application effects.
	ErrSubmissionUncertain = errors.New("broadcast: submission uncertain")
)

// operationError prints only trusted fixed operation/category text. Its causes
// remain accessible through errors.Is/As, so applications must not log unwrapped
// backend errors without applying their own redaction policy.
type operationError struct {
	// operation is fixed implementation text, never input or backend text.
	operation string
	// category is a trusted root sentinel.
	category error
	// cause retains diagnostic identity without printing it.
	cause error
}

// Error formats safe operation/category text only.
func (e *operationError) Error() string {
	return "broadcast: " + e.operation + ": " + e.category.Error()
}

// Unwrap preserves classification and the full diagnostic cause tree.
func (e *operationError) Unwrap() []error { return []error{e.category, e.cause} }

// safeError wraps fixed implementation text and a trusted sentinel safely.
func safeError(operation string, category, cause error) error {
	return &operationError{operation: operation, category: category, cause: cause}
}
