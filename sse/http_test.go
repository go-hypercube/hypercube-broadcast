package sse

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
)

func running(t *testing.T, f *testkit.Fanout, o Options) *Gateway {
	t.Helper()
	ready := make(chan struct{}, 1)
	prior := o.OnHealth
	o.OnHealth = func(ctx context.Context, h Health) {
		if prior != nil {
			prior(ctx, h)
		}
		if h.State == HealthConnected {
			select {
			case ready <- struct{}{}:
			default:
			}
		}
	}
	g, err := New(f, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := g.Close(ctx); err != nil {
			t.Error(err)
		}
		if f.Closed.Load() != 0 {
			t.Error("borrowed fanout closed")
		}
	})
	if err = g.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ready:
	case <-time.After(time.Second):
		t.Fatal("not ready")
	}
	return g
}

func probe(t *testing.T, g *Gateway, method, target, origin string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(method, target, nil)
	if origin != "" {
		r.Header.Set("Origin", origin)
	}
	w := httptest.NewRecorder()
	g.ServeHTTP(w, r)
	return w
}

func TestSSEAdmissionAllOrNothing(t *testing.T) {
	f := testkit.NewFanout()
	o := policies()
	o.Authorize = func(_ context.Context, _ Identity, ch string) error {
		if ch == "private" {
			return ErrForbidden
		}
		return nil
	}
	g := running(t, f, o)
	w := probe(t, g, "GET", "http://example.test/events?channel=public&channel=private", "")
	if w.Code != 403 || len(f.History()) != 0 {
		t.Fatalf("%d history=%v", w.Code, f.History())
	}
	for _, tc := range []struct {
		method, url string
		status      int
	}{{"POST", "/events", 405}, {"GET", "/events", 400}, {"GET", "/events?channel=bad*", 400}, {"GET", "/events?channel=x%zz", 400}, {"GET", "/events?channel=" + strings.Repeat("x", 8200), 414}} {
		w = probe(t, g, tc.method, tc.url, "")
		if w.Code != tc.status {
			t.Fatalf("%s: %d", tc.url, w.Code)
		}
		if tc.status == 405 && w.Header().Get("Allow") != "GET, HEAD" {
			t.Fatal(w.Header())
		}
	}
}

func TestSSEHEADFinite(t *testing.T) {
	f := testkit.NewFanout()
	g := running(t, f, policies())
	for range 10 {
		w := probe(t, g, "HEAD", "http://example.test/events?channel=one&channel=one", "")
		if w.Code != 204 || w.Body.Len() != 0 || w.Header().Get("Content-Type") != "" {
			t.Fatalf("%d %q %v", w.Code, w.Body.String(), w.Header())
		}
	}
	if len(f.History()) != 0 {
		t.Fatal("HEAD subscribed")
	}
	if err := g.Start(t.Context()); !errors.Is(err, ErrStarted) {
		t.Fatal(err)
	}
}

func TestSSEOriginAndForgedIdentity(t *testing.T) {
	f := testkit.NewFanout()
	o := policies()
	o.Authorize = func(_ context.Context, id Identity, _ string) error {
		if id.Subject != "trusted" {
			t.Error(id)
		}
		return nil
	}
	g := running(t, f, o)
	for _, origin := range []string{"null", "https://evil.test", "http://example.test http://example.test", "http://example.test/path", "http://user@example.test", "http://example.test:bad"} {
		if w := probe(t, g, "HEAD", "http://example.test/events?channel=one&subject=forged", origin); w.Code != 403 {
			t.Fatalf("%s: %d", origin, w.Code)
		}
	}
	if w := probe(t, g, "HEAD", "http://example.test/events?channel=one&subject=forged", "http://example.test:80"); w.Code != 204 {
		t.Fatal(w.Code)
	}
}

func TestSSEUnavailableRetryAfter(t *testing.T) {
	for _, tc := range []struct {
		err     error
		subject string
		status  int
	}{{ErrUnauthenticated, "", 401}, {nil, "", 401}, {ErrForbidden, "", 403}, {errors.New("private diagnostic"), "", 503}, {nil, "trusted", 503}, {errors.Join(broadcast.ErrUnavailable, ErrForbidden), "", 503}} {
		var calls atomic.Int32
		o := policies()
		o.Authenticate = func(context.Context, *http.Request) (Identity, error) {
			calls.Add(1)
			return Identity{Subject: tc.subject}, tc.err
		}
		g, err := New(testkit.NewFanout(), o)
		if err != nil {
			t.Fatal(err)
		}
		w := probe(t, g, "HEAD", "/events?channel=one", "")
		if w.Code != tc.status || calls.Load() != 1 {
			t.Fatalf("%d calls=%d", w.Code, calls.Load())
		}
		if w.Code == 503 && w.Header().Get("Retry-After") != "3" {
			t.Fatal(w.Header())
		}
		if strings.Contains(w.Body.String(), "private") {
			t.Fatal("diagnostic leaked")
		}
		if err = g.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSSEReplayHeaderIgnored(t *testing.T) {
	f := testkit.NewFanout()
	g := running(t, f, policies())
	r := httptest.NewRequest("HEAD", "/events?channel=one", nil)
	r.Header.Set("Last-Event-ID", "not-a-cursor")
	w := httptest.NewRecorder()
	g.ServeHTTP(w, r)
	if w.Code != 204 || len(f.History()) != 0 {
		t.Fatalf("%d %v", w.Code, f.History())
	}
}
