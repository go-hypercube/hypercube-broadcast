package integration

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-hypercube/hypercube-broadcast/examples/authenticated/internal/testdelivery"

	"github.com/go-hypercube/hypercube-broadcast/examples/authenticated/internal/exampleapp"
	"github.com/go-hypercube/hypercube-broadcast/sse"
)

func authApp(t *testing.T) *exampleapp.Application {
	t.Helper()
	notifications, protector, _ := testdelivery.Options(t)
	a, err := exampleapp.Open(t.Context(), exampleapp.Options{Notifications: notifications, JobPayloadEncryption: protector, DatabasePath: filepath.Join(t.TempDir(), "auth.sqlite"), Key: []byte(strings.Repeat("k", 32)), Namespace: "test"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
	})
	if err = a.Seed(t.Context(), "correct-example-password"); err != nil {
		t.Fatal(err)
	}
	return a
}

func credential(t *testing.T, a *exampleapp.Application, bearer bool) *http.Request {
	t.Helper()
	login, err := a.Login(t.Context(), "alice@example.test", "correct-example-password", bearer, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("GET", "/events?channel=orders.42&subject=forged", nil)
	if bearer {
		r.Header.Set("Authorization", "Bearer "+login.Tokens.AccessToken)
	} else {
		r.AddCookie(login.Cookie)
	}
	return r
}

func TestCookieRecheckReloadsSessionAndGrant(t *testing.T) {
	a := authApp(t)
	r := credential(t, a, false)
	id, err := a.Authenticate(t.Context(), r)
	if err != nil {
		t.Fatal(err)
	}
	other, err := exampleapp.Open(t.Context(), a.Options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = other.Close() }()
	if err = other.Revoke(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	if _, err = a.Authenticate(t.Context(), r); !errors.Is(err, sse.ErrUnauthenticated) {
		t.Fatalf("grant revocation not reloaded: %v", err)
	}
	r = credential(t, a, false)
	cookie, err := r.Cookie(a.Options().CookieName)
	if err != nil {
		t.Fatal(err)
	}
	session, err := other.Sessions.Load(t.Context(), cookie.Value)
	if err != nil {
		t.Fatal(err)
	}
	if err = session.Invalidate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err = a.Authenticate(t.Context(), r); !errors.Is(err, sse.ErrUnauthenticated) {
		t.Fatalf("destroyed session was cached: %v", err)
	}
}

func TestBearerRecheckValidatesTokenAndGrant(t *testing.T) {
	a := authApp(t)
	r := credential(t, a, true)
	id, err := a.Authenticate(t.Context(), r)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Revoke(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	if _, err = a.Authenticate(t.Context(), r); !errors.Is(err, sse.ErrUnauthenticated) {
		t.Fatal(err)
	}
	for _, bad := range []string{"Basic abc", "Bearer", "Bearer bad token", "Bearer invalid"} {
		r.Header.Set("Authorization", bad)
		if _, err = a.Authenticate(t.Context(), r); !errors.Is(err, sse.ErrUnauthenticated) {
			t.Fatal(err)
		}
	}
}

func TestPermissionChangeWithoutPrincipalChange(t *testing.T) {
	a := authApp(t)
	r := credential(t, a, false)
	id, err := a.Authenticate(t.Context(), r)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Authorize(t.Context(), id, "orders.42"); err != nil {
		t.Fatal(err)
	}
	if err = a.SetPermission(t.Context(), id.Subject, "orders.42", false); err != nil {
		t.Fatal(err)
	}
	fresh, err := a.Authenticate(t.Context(), r)
	if err != nil || fresh.Subject != id.Subject {
		t.Fatal(err)
	}
	if err = a.Authorize(t.Context(), fresh, "orders.42"); !errors.Is(err, sse.ErrForbidden) {
		t.Fatal(err)
	}
}

func TestForgedSubjectIgnored(t *testing.T) {
	a := authApp(t)
	r := credential(t, a, false)
	id, err := a.Authenticate(t.Context(), r)
	if err != nil || id.Subject != exampleapp.AliceID {
		t.Fatalf("%+v %v", id, err)
	}
	if err = a.Authorize(t.Context(), id, "account.bob"); !errors.Is(err, sse.ErrForbidden) {
		t.Fatal(err)
	}
}

func TestInvalidCookieDoesNotCreateSession(t *testing.T) {
	a := authApp(t)
	var before, after int
	if err := a.DB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM hypercube_sessions").Scan(&before); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("GET", "/events?channel=orders.42", nil)
	r.AddCookie(&http.Cookie{Name: a.Options().CookieName, Value: "invalid"})
	if _, err := a.Authenticate(t.Context(), r); !errors.Is(err, sse.ErrUnauthenticated) {
		t.Fatal(err)
	}
	if err := a.DB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM hypercube_sessions").Scan(&after); err != nil {
		t.Fatal(err)
	}
	if before != after {
		t.Fatal("invalid cookie created a session")
	}
}

func TestOperationalStoreFailureIsNotDenial(t *testing.T) {
	a := authApp(t)
	r := credential(t, a, false)
	if err := a.DB.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Authenticate(t.Context(), r); err == nil || errors.Is(err, sse.ErrUnauthenticated) || errors.Is(err, sse.ErrForbidden) {
		t.Fatalf("operational failure misclassified: %v", err)
	}
}

func TestAuthoritativePermissionRevokesLiveSSE(t *testing.T) {
	a := authApp(t)
	r := credential(t, a, false)
	ready := make(chan struct{}, 1)
	o := sse.DefaultOptions()
	o.Authenticate = a.Authenticate
	o.Authorize = a.Authorize
	o.RecheckInterval = 5 * time.Millisecond
	o.OnHealth = func(_ context.Context, h sse.Health) {
		if h.State == sse.HealthConnected {
			ready <- struct{}{}
		}
	}
	fanout, err := exampleapp.Memory("live-auth")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fanout.Close(context.Background()) }()
	g, err := sse.New(fanout, o)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = g.Close(context.Background()) }()
	if err = g.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	wait(t, ready)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w := newProbeWriter()
	done := make(chan struct{})
	go func() { defer close(done); g.ServeHTTP(w, r.WithContext(ctx)) }()
	defer func() { cancel(); wait(t, done) }()
	wait(t, w.frames)
	if err = a.SetPermission(t.Context(), exampleapp.AliceID, "orders.42", false); err != nil {
		t.Fatal(err)
	}
	if frame := wait(t, w.frames); frame != "event: stream.end\ndata: {\"reason\":\"forbidden\"}\n\n" {
		t.Fatal(frame)
	}
	wait(t, done)
}

func TestFiniteEndpointsPreserveOperationalAuthorizationFailure(t *testing.T) {
	a := authApp(t)
	identity := credential(t, a, false)
	if _, err := a.DB.ExecContext(t.Context(), "DROP TABLE broadcast_example_members"); err != nil {
		t.Fatal(err)
	}
	for _, endpoint := range []struct{ method, path, body string }{{"GET", "/demo/state?channel=orders.42", ""}, {"POST", "/demo/publish", `{"channel":"orders.42"}`}} {
		request := httptest.NewRequest(endpoint.method, endpoint.path, strings.NewReader(endpoint.body))
		request.Header.Set("Cookie", identity.Header.Get("Cookie"))
		request.Header.Set("Content-Type", "application/json")
		response := httptest.NewRecorder()
		a.Handler(nil).ServeHTTP(response, request)
		if response.Code != http.StatusServiceUnavailable {
			t.Errorf("operational ACL failure returned %d", response.Code)
		}
	}
}
