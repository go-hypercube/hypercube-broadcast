package websocket

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sdk "github.com/coder/websocket"
	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
)

func commandOptions(handler MessageHandlerFunc) Options {
	o := policies()
	o.AuthorizeMessage = func(context.Context, Identity, Request) error { return nil }
	o.Handler = handler
	o.CloseTimeout = 20 * time.Millisecond
	return o
}

func commandPeer(t *testing.T, o Options) (*Gateway, *sdk.Conn) {
	t.Helper()
	g := running(t, testkit.NewFanout(), o)
	s := httptest.NewServer(g)
	t.Cleanup(s.Close)
	c := connect(t, s.URL, nil)
	frame(t, c)
	return g, c
}

func send(t *testing.T, c *sdk.Conn, raw string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := c.Write(ctx, sdk.MessageText, []byte(raw)); err != nil {
		t.Fatal(err)
	}
}

const firstRequest = `{"type":"request","id":"1","action":"chat.send","data":{"room":"7","subject":"forged"}}`

func TestRequestReply(t *testing.T) {
	_, c := commandPeer(t, commandOptions(func(_ context.Context, id Identity, r Request) (json.RawMessage, error) {
		if id.Subject != "user" || r.Action != "chat.send" || r.ID != "1" {
			return nil, errors.New("wrong trusted arguments")
		}
		return []byte(`{"messageId":"42"}`), nil
	}))
	send(t, c, firstRequest)
	got := frame(t, c)
	if string(got["type"]) != `"result"` || string(got["id"]) != `"1"` || string(got["data"]) != `{"messageId":"42"}` {
		t.Fatal(got)
	}
}

func TestRequestReauthenticatesEveryCommand(t *testing.T) {
	var revoked atomic.Bool
	var calls atomic.Int32
	o := commandOptions(func(context.Context, Identity, Request) (json.RawMessage, error) {
		calls.Add(1)
		return []byte(`null`), nil
	})
	o.Reauthorization = ReauthorizeOnConnect
	o.Authenticate = func(context.Context, *http.Request) (Identity, error) {
		if revoked.Load() {
			return Identity{}, ErrUnauthenticated
		}
		return Identity{Subject: "user"}, nil
	}
	_, c := commandPeer(t, o)
	revoked.Store(true)
	send(t, c, firstRequest)
	got := frame(t, c)
	if string(got["type"]) != `"stream.end"` || calls.Load() != 0 {
		t.Fatal(got, calls.Load())
	}
}

func TestActionPermissionIndependentOfSubscription(t *testing.T) {
	var calls atomic.Int32
	o := commandOptions(func(context.Context, Identity, Request) (json.RawMessage, error) {
		calls.Add(1)
		return []byte(`null`), nil
	})
	o.AuthorizeMessage = func(context.Context, Identity, Request) error { return ErrForbidden }
	_, c := commandPeer(t, o)
	send(t, c, firstRequest)
	got := frame(t, c)
	if string(got["type"]) != `"error"` || !strings.Contains(string(got["error"]), `"code":"forbidden"`) || calls.Load() != 0 {
		t.Fatal(got)
	}
}

func TestForgedSenderIgnored(t *testing.T) {
	_, c := commandPeer(t, commandOptions(func(_ context.Context, id Identity, r Request) (json.RawMessage, error) {
		if id.Subject != "user" {
			t.Error("forged sender trusted")
		}
		return json.Marshal(id.Subject)
	}))
	send(t, c, firstRequest)
	if string(frame(t, c)["data"]) != `"user"` {
		t.Fatal("wrong sender")
	}
}

func TestUnknownAction(t *testing.T) {
	for _, o := range []Options{policies(), commandOptions(func(context.Context, Identity, Request) (json.RawMessage, error) { return nil, ErrUnknownAction })} {
		_, c := commandPeer(t, o)
		send(t, c, firstRequest)
		got := frame(t, c)
		if !strings.Contains(string(got["error"]), `"code":"unknown_action"`) || !strings.Contains(string(got["error"]), `"outcome":"rejected"`) {
			t.Fatal(got)
		}
	}
}

func TestHandlerRunsOnce(t *testing.T) {
	var calls atomic.Int32
	_, c := commandPeer(t, commandOptions(func(context.Context, Identity, Request) (json.RawMessage, error) {
		calls.Add(1)
		return []byte(`null`), nil
	}))
	send(t, c, firstRequest)
	frame(t, c)
	_ = c.CloseNow()
	if calls.Load() != 1 {
		t.Fatal(calls.Load())
	}
}

func TestSequenceCannotRepeatRequest(t *testing.T) {
	var calls atomic.Int32
	g, c := commandPeer(t, commandOptions(func(context.Context, Identity, Request) (json.RawMessage, error) {
		calls.Add(1)
		return []byte(`null`), nil
	}))
	send(t, c, firstRequest)
	frame(t, c)
	send(t, c, firstRequest)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	for {
		_, _, err := c.Read(ctx)
		if err != nil {
			break
		}
	}
	if err := g.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatal(calls.Load())
	}
}

func TestHandlerPanicAndCancellation(t *testing.T) {
	for _, mode := range []string{"panic", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			o := commandOptions(func(ctx context.Context, _ Identity, _ Request) (json.RawMessage, error) {
				if mode == "panic" {
					panic("secret")
				}
				<-ctx.Done()
				return nil, ctx.Err()
			})
			o.MessageTimeout = 20 * time.Millisecond
			_, c := commandPeer(t, o)
			send(t, c, firstRequest)
			got := frame(t, c)
			if string(got["type"]) != `"error"` || strings.Contains(string(got["error"]), "secret") || !strings.Contains(string(got["error"]), `"outcome":"unknown"`) {
				t.Fatal(got)
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			for {
				_, _, err := c.Read(ctx)
				if err != nil {
					break
				}
			}
		})
	}
}

func TestHandlerResultLimit(t *testing.T) {
	for _, data := range []string{`invalid`, `"` + strings.Repeat("x", 300) + `"`} {
		o := commandOptions(func(context.Context, Identity, Request) (json.RawMessage, error) { return []byte(data), nil })
		o.MaxResultBytes = 200
		_, c := commandPeer(t, o)
		send(t, c, firstRequest)
		got := frame(t, c)
		if string(got["type"]) != `"error"` || !strings.Contains(string(got["error"]), `"outcome":"unknown"`) {
			t.Fatal(got)
		}
	}
}

func TestCommitThenLostReplyUnknown(t *testing.T) {
	committed, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	o := commandOptions(func(context.Context, Identity, Request) (json.RawMessage, error) {
		calls.Add(1)
		close(committed)
		<-release
		return []byte(`null`), nil
	})
	g, c := commandPeer(t, o)
	send(t, c, firstRequest)
	<-committed
	_ = c.CloseNow()
	close(release)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := g.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatal(calls.Load())
	}
}

func TestHandlerCallbackSerialWithRevocation(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var active atomic.Int32
	var overlap atomic.Bool
	o := commandOptions(func(context.Context, Identity, Request) (json.RawMessage, error) {
		if active.Add(1) != 1 {
			overlap.Store(true)
		}
		close(entered)
		<-release
		active.Add(-1)
		return []byte(`null`), nil
	})
	o.RecheckInterval = time.Millisecond
	o.Authenticate = func(context.Context, *http.Request) (Identity, error) {
		if active.Load() != 0 {
			overlap.Store(true)
		}
		return Identity{Subject: "user"}, nil
	}
	g, c := commandPeer(t, o)
	send(t, c, firstRequest)
	<-entered
	close(release)
	frame(t, c)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := g.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if overlap.Load() {
		t.Fatal("concurrent callbacks")
	}
}

func TestHandlersConcurrentAcrossConnections(t *testing.T) {
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	o := commandOptions(func(context.Context, Identity, Request) (json.RawMessage, error) {
		entered <- struct{}{}
		<-release
		return []byte(`null`), nil
	})
	g := running(t, testkit.NewFanout(), o)
	s := httptest.NewServer(g)
	defer s.Close()
	a, b := connect(t, s.URL, nil), connect(t, s.URL, nil)
	frame(t, a)
	frame(t, b)
	send(t, a, firstRequest)
	send(t, b, firstRequest)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	for range 2 {
		select {
		case <-entered:
		case <-ctx.Done():
			close(release)
			t.Fatal("connections serialized globally")
		}
	}
	close(release)
	frame(t, a)
	frame(t, b)
}

func TestUncooperativeHandlerRetainsDependencies(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	o := commandOptions(func(context.Context, Identity, Request) (json.RawMessage, error) {
		close(entered)
		<-release
		return []byte(`null`), nil
	})
	g, c := commandPeer(t, o)
	send(t, c, firstRequest)
	<-entered
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	err := g.Close(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		close(release)
		t.Fatal(err)
	}
	close(release)
	ctx2, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	if err = g.Close(ctx2); err != nil {
		t.Fatal(err)
	}
}

func TestHandlerErrorOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		err     error
		outcome string
	}{
		{"safe", &ClientError{Code: "bad_text", Message: "Choose text"}, "rejected"},
		{"unknown_action", ErrUnknownAction, "rejected"},
		{"ordinary", errors.New("secret"), "unknown"},
		{"handler_forbidden_may_follow_commit", ErrForbidden, "unknown"},
		{"timeout_with_denial", errors.Join(ErrUnknownAction, context.DeadlineExceeded), "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, c := commandPeer(t, commandOptions(func(context.Context, Identity, Request) (json.RawMessage, error) { return nil, tc.err }))
			send(t, c, firstRequest)
			got := frame(t, c)
			if !strings.Contains(string(got["error"]), `"outcome":"`+tc.outcome+`"`) || strings.Contains(string(got["error"]), "secret") {
				t.Fatal(got)
			}
		})
	}
}
