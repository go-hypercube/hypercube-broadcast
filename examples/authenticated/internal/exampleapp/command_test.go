package exampleapp

import (
	"context"
	"errors"
	"flag"
	"io"
	"testing"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

func TestApplicationNamespaceIndependentOfBroadcastNamespace(t *testing.T) {
	flags := flag.NewFlagSet("example", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	options := commandFlags(flags)
	if err := flags.Parse([]string{"--namespace", "fanout-a", "--app-namespace", "shared-auth"}); err != nil {
		t.Fatal(err)
	}
	if options.backend.Namespace != "fanout-a" || options.applicationNamespace != "shared-auth" {
		t.Fatal("broadcast namespace changed authoritative session scope")
	}
}

func TestPublicationFailureClassification(t *testing.T) {
	for _, item := range []struct {
		err    error
		reason string
	}{{errors.Join(broadcast.ErrUnavailable, broadcast.ErrSubmissionUncertain), "submission_uncertain"}, {broadcast.ErrRejected, "rejected"}, {broadcast.ErrInvalidEvent, "invalid_event"}, {broadcast.ErrTooLarge, "invalid_event"}, {context.DeadlineExceeded, "unavailable"}} {
		if got := publicationFailure(item.err); got != item.reason {
			t.Fatalf("classification=%s want=%s", got, item.reason)
		}
	}
}
