package websocket

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sdk "github.com/coder/websocket"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
)

func closeCode(t *testing.T, c *sdk.Conn) sdk.StatusCode {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	for {
		_, _, err := c.Read(ctx)
		if err != nil {
			return sdk.CloseStatus(err)
		}
	}
}

func TestInboundCountAndByteOverflow(t *testing.T) {
	for _, byBytes := range []bool{false, true} {
		t.Run(fmt.Sprint(byBytes), func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			defer close(release)
			o := commandOptions(func(ctx context.Context, _ Identity, _ Request) (json.RawMessage, error) {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
				}
				return []byte(`null`), nil
			})
			o.MessageTimeout = time.Second
			o.InboundBufferMessages = 1
			o.InboundBurst = 100
			o.MaxMessageBytes = 256
			o.InboundBufferBytes = 256
			if byBytes {
				o.InboundBufferMessages = 16
			}
			_, c := commandPeer(t, o)
			send(t, c, firstRequest)
			<-entered
			for i := 2; i <= 8; i++ {
				raw := fmt.Sprintf(`{"type":"request","id":"%d","action":"a","data":"%s"}`, i, strings.Repeat("x", 100))
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				err := c.Write(ctx, sdk.MessageText, []byte(raw))
				cancel()
				if err != nil {
					break
				}
			}
			if code := closeCode(t, c); code != 1008 {
				t.Fatal("overflow close", code)
			}
		})
	}
}

func TestInboundRateAndControlFlood(t *testing.T) {
	for _, control := range []bool{false, true} {
		t.Run(fmt.Sprint(control), func(t *testing.T) {
			o := policies()
			o.InboundBurst = 2
			o.InboundMessagesPerSecond = 1
			o.CloseTimeout = 20 * time.Millisecond
			_, c := commandPeer(t, o)
			if control {
				result := make(chan sdk.StatusCode, 1)
				go func() {
					ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
					defer cancel()
					for {
						_, _, err := c.Read(ctx)
						if err != nil {
							result <- sdk.CloseStatus(err)
							return
						}
					}
				}()
				for range 4 {
					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					_ = c.Ping(ctx)
					cancel()
				}
				if code := <-result; code != 1008 {
					t.Fatal("control rate close", code)
				}
				return
			} else {
				for i := 1; i <= 4; i++ {
					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					_ = c.Write(ctx, sdk.MessageText, []byte(fmt.Sprintf(`{"type":"request","id":"%d","action":"a","data":null}`, i)))
					cancel()
				}
			}

			if code := closeCode(t, c); code != 1008 {
				t.Fatal("rate close", code)
			}
		})
	}
}

func TestOversizeFragmentedMessage(t *testing.T) {
	o := policies()
	o.MaxMessageBytes = 64
	_, c := commandPeer(t, o)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	w, err := c.Writer(ctx, sdk.MessageText)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = w.Write([]byte(strings.Repeat("x", 5000)))
	_ = w.Close()
	if code := closeCode(t, c); code != 1009 {
		t.Fatal(code)
	}
}

func TestBinaryRejected(t *testing.T) {
	_, c := commandPeer(t, policies())
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := c.Write(ctx, sdk.MessageBinary, []byte("binary")); err != nil {
		t.Fatal(err)
	}
	if code := closeCode(t, c); code != 1003 {
		t.Fatal(code)
	}
}

func TestSlowBrowserDoesNotBlockOtherClients(t *testing.T) {
	f := testkit.NewFanout()
	o := policies()
	o.ClientBufferEvents = 1
	o.CloseTimeout = 20 * time.Millisecond
	g := running(t, f, o)
	entered, closed := make(chan struct{}), make(chan struct{})
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("slow") == "1" {
			w = &stalledWriter{ResponseWriter: w, entered: entered, closed: closed, passWrites: 1}
		}
		g.ServeHTTP(w, r)
	}))
	defer s.Close()
	slow, fast := connect(t, s.URL+"?channel=room.1&slow=1", nil), connect(t, s.URL+"?channel=room.1", nil)
	frame(t, slow)
	frame(t, fast)
	if err := f.Publish(t.Context(), wireEvent("room.1")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("slow peer was not actually blocked")
	}
	if string(frame(t, fast)["type"]) != `"broadcast"` {
		t.Fatal("other client blocked")
	}
	for range 2 {
		if err := f.Publish(t.Context(), wireEvent("room.1")); err != nil {
			t.Fatal(err)
		}
		frame(t, fast)
	}
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("full slow peer queue retained its blocked writer")
	}
}

func TestBlockedHandlerBoundedQueue(t *testing.T) {
	entered := make(chan struct{})
	o := commandOptions(func(ctx context.Context, _ Identity, _ Request) (json.RawMessage, error) {
		close(entered)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	o.InboundBufferMessages = 1
	_, c := commandPeer(t, o)
	send(t, c, firstRequest)
	<-entered
	send(t, c, `{"type":"request","id":"2","action":"a","data":null}`)
	send(t, c, `{"type":"request","id":"3","action":"a","data":null}`)
	if code := closeCode(t, c); code != 1008 {
		t.Fatal(code)
	}
}

func TestDueRevocationNotStarvedByCommands(t *testing.T) {
	var revoked atomic.Bool
	var calls atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	o := commandOptions(func(context.Context, Identity, Request) (json.RawMessage, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
		}
		return []byte(`null`), nil
	})
	o.Reauthorization = ReauthorizePeriodic
	o.RecheckInterval = 5 * time.Millisecond
	o.Authorize = func(context.Context, Identity, string) error {
		if revoked.Load() {
			return ErrForbidden
		}
		return nil
	}
	_, c := subscriptionPeer(t, testkit.NewFanout(), o, "?channel=room.1")
	send(t, c, firstRequest)
	<-entered
	for i := 2; i <= 10; i++ {
		send(t, c, fmt.Sprintf(`{"type":"request","id":"%d","action":"a","data":null}`, i))
	}
	revoked.Store(true)
	due := time.AfterFunc(2*o.RecheckInterval, func() { close(release) })
	defer due.Stop()
	if code := closeCode(t, c); code != 4403 {
		t.Fatal(code)
	}
	if calls.Load() != 1 {
		t.Fatal("due policy check was postponed by another command", calls.Load())
	}
}

func TestBackendGapDropsQueuedBroadcasts(t *testing.T) {
	f := testkit.NewFanout()
	o := policies()
	o.ReconnectMinDelay = time.Second
	_, c := subscriptionPeer(t, f, o, "?channel=room.1")
	f.Latest().Fail(broadcast.ErrUnavailable)
	got := frame(t, c)
	if string(got["type"]) != `"stream.reset"` {
		t.Fatal(got)
	}
	if code := closeCode(t, c); code != 1012 {
		t.Fatal(code)
	}
}

func TestResetNotBlockedByFullQueue(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	f := testkit.NewFanout()
	o := commandOptions(func(ctx context.Context, _ Identity, _ Request) (json.RawMessage, error) {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return []byte(`null`), nil
	})
	o.ClientBufferEvents = 1
	o.ReconnectMinDelay = time.Second
	_, c := subscriptionPeer(t, f, o, "?channel=room.1")
	send(t, c, firstRequest)
	<-entered
	if err := f.Publish(t.Context(), wireEvent("room.1")); err != nil {
		t.Fatal(err)
	}
	f.Latest().Fail(broadcast.ErrUnavailable)
	// Handler cancellation must return to the coordinator, where reset outranks
	// the queued event/result. No full event queue can hold the terminal signal.
	got := frame(t, c)
	if string(got["type"]) != `"stream.reset"` {
		t.Fatal(got)
	}
}

func TestHealthAnd503DuringRecovery(t *testing.T) {
	f := testkit.NewFanout()
	o := policies()
	o.ReconnectMinDelay = time.Second
	gap := make(chan struct{}, 1)
	o.OnHealth = func(_ context.Context, h Health) {
		if h.State == HealthReconnecting {
			gap <- struct{}{}
		}
	}
	g := running(t, f, o)
	s := httptest.NewServer(g)
	defer s.Close()
	f.Latest().Fail(broadcast.ErrUnavailable)
	select {
	case <-gap:
	case <-time.After(time.Second):
		t.Fatal("no recovery")
	}
	res, err := http.Head(s.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != 503 || res.Header.Get("Retry-After") == "" {
		t.Fatal(res.StatusCode, res.Header)
	}
}

func TestReconnectDoesNotReplayCommandsOrPublications(t *testing.T) {
	var calls atomic.Int32
	f := testkit.NewFanout()
	o := commandOptions(func(context.Context, Identity, Request) (json.RawMessage, error) {
		calls.Add(1)
		return []byte(`null`), nil
	})
	g := running(t, f, o)
	s := httptest.NewServer(g)
	defer s.Close()
	a := connect(t, s.URL+"?channel=room.1", nil)
	frame(t, a)
	send(t, a, firstRequest)
	frame(t, a)
	_ = a.CloseNow()
	if err := f.Publish(t.Context(), wireEvent("room.1")); err != nil {
		t.Fatal(err)
	}
	b := connect(t, s.URL+"?channel=room.1", nil)
	frame(t, b)
	send(t, b, firstRequest)
	if string(frame(t, b)["type"]) != `"result"` {
		t.Fatal("publication replayed into fresh connection")
	}
	if calls.Load() != 2 {
		t.Fatal(calls.Load())
	}
}
