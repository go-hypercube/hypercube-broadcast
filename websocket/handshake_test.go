package websocket

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	sdk "github.com/coder/websocket"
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
	if err = g.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := g.Close(ctx); err != nil {
			t.Error(err)
		}
		if f.Closed.Load() != 0 {
			t.Error("closed borrowed fanout")
		}
	})
	select {
	case <-ready:
	case <-time.After(time.Second):
		t.Fatal("gateway not ready")
	}
	return g
}

func connect(t *testing.T, url string, headers http.Header) *sdk.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	c, _, err := sdk.Dial(ctx, "ws"+strings.TrimPrefix(url, "http"), &sdk.DialOptions{Subprotocols: []string{subprotocol}, HTTPHeader: headers})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.CloseNow() })
	return c
}

func frame(t *testing.T, c *sdk.Conn) map[string]json.RawMessage {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	typ, raw, err := c.Read(ctx)
	if err != nil || typ != sdk.MessageText {
		t.Fatal(string(raw), err)
	}
	var v map[string]json.RawMessage
	if err = json.Unmarshal(raw, &v); err != nil {
		t.Fatal(string(raw), err)
	}
	return v
}

func TestUpgradeAuthenticatedBefore101(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	o := policies()
	o.Authenticate = func(ctx context.Context, r *http.Request) (Identity, error) {
		once.Do(func() { close(entered) })
		select {
		case <-release:
		case <-ctx.Done():
			return Identity{}, ctx.Err()
		}
		return Identity{}, ErrUnauthenticated
	}
	f := testkit.NewFanout()
	g := running(t, f, o)
	s := httptest.NewServer(g)
	defer s.Close()
	result := make(chan int, 1)
	go func() {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, res, _ := sdk.Dial(ctx, "ws"+strings.TrimPrefix(s.URL, "http"), &sdk.DialOptions{Subprotocols: []string{subprotocol}})
		if res == nil {
			result <- 0
		} else {
			_ = res.Body.Close()
			result <- res.StatusCode
		}
	}()
	<-entered
	select {
	case code := <-result:
		t.Fatalf("upgraded before authentication: %d", code)
	default:
	}
	close(release)
	if code := <-result; code != 401 {
		t.Fatal(code)
	}
	if len(f.History()) != 0 {
		t.Fatal("unauthenticated subscription")
	}
}

func TestUpgradeDeniedMixedChannels(t *testing.T) {
	o := policies()
	o.Authorize = func(_ context.Context, _ Identity, ch string) error {
		if ch == "denied" {
			return ErrForbidden
		}
		return nil
	}
	f := testkit.NewFanout()
	g := running(t, f, o)
	s := httptest.NewServer(g)
	defer s.Close()
	_, res, err := sdk.Dial(t.Context(), "ws"+strings.TrimPrefix(s.URL, "http")+"?channel=allowed&channel=denied", &sdk.DialOptions{Subprotocols: []string{subprotocol}})
	if err == nil || res == nil || res.StatusCode != 403 {
		t.Fatal(res, err)
	}
	_ = res.Body.Close()
	if len(f.History()) != 0 {
		t.Fatal("partial admission")
	}
}

func TestUpgradeSubprotocolRequired(t *testing.T) {
	g := running(t, testkit.NewFanout(), policies())
	s := httptest.NewServer(g)
	defer s.Close()
	for _, protocols := range [][]string{nil, {"wrong"}} {
		_, res, err := sdk.Dial(t.Context(), "ws"+strings.TrimPrefix(s.URL, "http"), &sdk.DialOptions{Subprotocols: protocols})
		if err == nil || res == nil || res.StatusCode != 426 {
			t.Fatal(res, err)
		}
		_ = res.Body.Close()
	}
}

func TestWebSocketOrigin(t *testing.T) {
	for _, allow := range []bool{false, true} {
		t.Run(map[bool]string{false: "default", true: "explicit"}[allow], func(t *testing.T) {
			o := policies()
			if allow {
				o.CheckOrigin = func(context.Context, *http.Request) error { return nil }
			}
			g := running(t, testkit.NewFanout(), o)
			s := httptest.NewServer(g)
			defer s.Close()
			c, res, err := sdk.Dial(t.Context(), "ws"+strings.TrimPrefix(s.URL, "http"), &sdk.DialOptions{Subprotocols: []string{subprotocol}, HTTPHeader: http.Header{"Origin": {"https://foreign.test"}}})
			if allow {
				if err != nil {
					t.Fatal(err)
				}
				_ = c.CloseNow()
			} else {
				if err == nil || res.StatusCode != 403 {
					t.Fatal(res, err)
				}
			}
			if res != nil && res.Body != nil {
				_ = res.Body.Close()
			}
		})
	}
}

func TestWebSocketHEAD(t *testing.T) {
	f := testkit.NewFanout()
	g := running(t, f, policies())
	s := httptest.NewServer(g)
	defer s.Close()
	res, err := http.Head(s.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != 204 || len(f.History()) != 0 {
		t.Fatal(res.StatusCode, f.History())
	}
}

func TestUpgradeFailureReleasesReferences(t *testing.T) {
	o := policies()
	o.MaxConnections = 1
	f := testkit.NewFanout()
	g := running(t, f, o)
	r := httptest.NewRequest("GET", "http://example.test/?channel=room.1", nil)
	r.Header.Set("Connection", "Upgrade")
	r.Header.Set("Upgrade", "websocket")
	r.Header.Set("Sec-WebSocket-Version", "13")
	r.Header.Set("Sec-WebSocket-Key", "AAAAAAAAAAAAAAAAAAAAAA==")
	r.Header.Set("Sec-WebSocket-Protocol", subprotocol)
	w := httptest.NewRecorder()
	g.ServeHTTP(w, r)
	if w.Code != 500 {
		t.Fatal(w.Code)
	}
	s := httptest.NewServer(g)
	defer s.Close()
	c := connect(t, s.URL+"?channel=room.1", nil)
	if string(frame(t, c)["type"]) != `"stream.ready"` {
		t.Fatal("not ready")
	}
}

func TestBackendGenerationChangesDuringUpgrade(t *testing.T) {
	f := testkit.NewFanout()
	o := policies()
	o.ReconnectMinDelay = time.Second
	gap := make(chan struct{})
	var gapOnce sync.Once
	o.OnHealth = func(_ context.Context, h Health) {
		if h.State == HealthReconnecting {
			gapOnce.Do(func() { close(gap) })
		}
	}
	g := running(t, f, o)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.ServeHTTP(&failingUpgrade{ResponseWriter: w, fail: func() { f.Latest().Fail(broadcast.ErrUnavailable); <-gap }}, r)
	}))
	defer s.Close()
	c, res, err := sdk.Dial(t.Context(), "ws"+strings.TrimPrefix(s.URL, "http")+"?channel=room.1", &sdk.DialOptions{Subprotocols: []string{subprotocol}})
	if res != nil && res.Body != nil {
		_ = res.Body.Close()
	}
	if err == nil {
		defer func() { _ = c.CloseNow() }()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, raw, err := c.Read(ctx)
		if err == nil && strings.Contains(string(raw), "stream.ready") {
			t.Fatal("false ready after fenced generation")
		}
	}
}

// fail after 101 is committed, but before the handler receives the socket.
type failingUpgrade struct {
	http.ResponseWriter
	fail func()
}

func (w *failingUpgrade) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *failingUpgrade) WriteHeader(code int) {
	if code == 101 {
		w.fail()
	}
	w.ResponseWriter.WriteHeader(code)
}

func TestReaderInterruptedOnClose(t *testing.T) {
	f := testkit.NewFanout()
	g := running(t, f, policies())
	s := httptest.NewServer(g)
	defer s.Close()
	c := connect(t, s.URL, nil)
	frame(t, c)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := g.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if g.Health().State != HealthClosed {
		t.Fatal(g.Health())
	}
	for {
		if _, _, err := c.Read(ctx); err != nil {
			break
		}
	}
	if err := g.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := g.Start(ctx); !errors.Is(err, broadcast.ErrClosed) {
		t.Fatal(err)
	}
}
