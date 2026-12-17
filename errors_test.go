package broadcast

import (
	"errors"
	"strings"
	"testing"
)

// secretError models an SDK cause that must be inspectable but never printed.
type secretError struct{ secret string }

func (e *secretError) Error() string { return e.secret }

func TestSafeErrorUnwrap(t *testing.T) {
	cause := &secretError{"password=private-secret room:private"}
	nested := errors.Join(errors.New("token=private-token"), cause)
	err := safeError("publish", ErrSubmissionUncertain, errors.Join(ErrUnavailable, nested))
	if strings.Contains(err.Error(), "private") || strings.Contains(err.Error(), "password") || strings.Contains(err.Error(), "token=") {
		t.Fatal("unsafe printable cause")
	}
	for _, want := range []error{ErrSubmissionUncertain, ErrUnavailable, cause} {
		if !errors.Is(err, want) {
			t.Fatal("lost cause/category")
		}
	}
	var got *secretError
	if !errors.As(err, &got) || got != cause {
		t.Fatal("lost typed cause")
	}
}
