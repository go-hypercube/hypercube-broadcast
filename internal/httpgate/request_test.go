package httpgate

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/stream"
)

func TestFiniteRequestValidation(t *testing.T) {
	for _, tc := range []struct {
		target, method      string
		allow               bool
		maxURL, maxChannels int
		status              int
	}{
		{"/events?channel=room:1&channel=room:1", "GET", false, 8192, 2, 0},
		{"/events?channel=room:1&channel=room:1&channel=room:1", "GET", false, 8192, 2, 400},
		{"/events?channel=bad*", "GET", false, 8192, 2, 400},
		{"/events?channel=%xx", "GET", false, 8192, 2, 400},
		{"/events", "GET", false, 8192, 2, 400},
		{"/events", "GET", true, 8192, 2, 0},
		{"/events?channel=room:1", "POST", false, 8192, 2, 405},
		{"/events?channel=room:1", "HEAD", false, 4, 2, 414},
		{"/events?channel=%xx", "GET", false, 4, 2, 414},
	} {
		r := httptest.NewRequest(tc.method, tc.target, nil)
		channels, err := Channels(r, Limits{AllowEmpty: tc.allow, MaxURLBytes: tc.maxURL, MaxChannels: tc.maxChannels})
		if tc.status == 0 {
			if err != nil {
				t.Fatal(err)
			}
			if len(channels) > 1 {
				t.Fatal("duplicate channels retained")
			}
		} else if Status(err) != tc.status {
			t.Fatalf("%s: status=%d err=%v", tc.target, Status(err), err)
		}
	}
	for _, tc := range []struct {
		err    error
		status int
	}{{stream.ErrUnauthenticated, 401}, {stream.ErrForbidden, 403}, {stream.ErrCapacity, 503}, {broadcast.ErrUnavailable, 503}, {context.DeadlineExceeded, 503}, {errors.New("private diagnostic"), 503}} {
		if Status(tc.err) != tc.status {
			t.Fatal(tc.err, Status(tc.err))
		}
	}
}

func TestOriginCanonicalization(t *testing.T) {
	for _, tc := range []struct {
		target, origin string
		allow          bool
	}{
		{"http://example.test/events", "", true},
		{"http://example.test/events", "http://EXAMPLE.test:80", true},
		{"https://example.test/events", "https://example.test:443", true},
		{"http://[::1]/events", "http://[0:0:0:0:0:0:0:1]:80", true},
		{"https://example.test/events", "http://example.test", false},
		{"http://example.test/events", "http://example.test:81", false},
		{"http://example.test/events", "null", false},
		{"http://example.test/events", "http://user@example.test", false},
		{"http://example.test/events", "http://example.test/extra", false},
		{"http://example.test/events", "http://example.test?", false},
		{"http://example.test/events", "http://example.test#", false},
		{"http://example.test/events", "http://example.test, http://evil.test", false},
	} {
		r := httptest.NewRequest(http.MethodGet, tc.target, nil)
		if tc.origin != "" {
			r.Header.Set("Origin", tc.origin)
		}
		if err := CheckOrigin(t.Context(), r); (err == nil) != tc.allow {
			t.Fatalf("%s vs %s: %v", tc.target, tc.origin, err)
		}
	}
	r := httptest.NewRequest(http.MethodGet, "http://example.test/events", nil)
	r.Header["Origin"] = []string{"http://example.test", "http://example.test"}
	if !errors.Is(CheckOrigin(t.Context(), r), stream.ErrForbidden) {
		t.Fatal("multiple origins allowed")
	}
	r.Header.Set("Origin", "https://proxy.test")
	r.Header.Set("X-Forwarded-Host", "proxy.test")
	r.Header.Set("X-Forwarded-Proto", "https")
	if !errors.Is(CheckOrigin(t.Context(), r), stream.ErrForbidden) {
		t.Fatal("untrusted proxy headers granted origin")
	}
}
