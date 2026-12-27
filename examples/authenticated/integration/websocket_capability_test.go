package integration

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	sdk "github.com/coder/websocket"
	"github.com/go-hypercube/go-hypercube/session"
	"github.com/go-hypercube/go-hypercube/web"
	memorycache "github.com/go-hypercube/hypercube-cache-memory"
)

// This proof uses the actual framework response writer and route tracker.
func TestSDKHypercubeWriterUpgrade(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	host := framework(t)
	sessions, err := session.New(session.Options{Store: session.CacheStore{Cache: memorycache.New()}})
	if err != nil {
		t.Fatal(err)
	}
	server := web.New(host, web.WithSessionProvider(sessions), web.WithDevelopment(true), web.WithCSRFKey([]byte(strings.Repeat("k", 32))))
	joined := make(chan error, 1)
	server.Get("/ws", func(c *web.Context) error {
		socket, err := sdk.Accept(c.Response, c.Request, &sdk.AcceptOptions{Subprotocols: []string{"hypercube.broadcast.v1"}, CompressionMode: sdk.CompressionDisabled})
		if err != nil {
			joined <- err
			return nil
		}
		defer func() { _ = socket.CloseNow() }()
		socket.SetReadLimit(64)
		if err = socket.Write(ctx, sdk.MessageText, []byte("ready")); err != nil {
			joined <- err
			return nil
		}
		readCtx, stop := context.WithCancel(ctx)
		stop()
		_, _, err = socket.Read(readCtx)
		if err == nil {
			err = errors.New("canceled read succeeded")
		} else {
			err = nil
		}
		joined <- err
		return nil
	})
	handler, err := server.Handler(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewServer(handler)
	defer s.Close()
	socket, _, err := sdk.Dial(ctx, "ws"+strings.TrimPrefix(s.URL, "http")+"/ws", &sdk.DialOptions{Subprotocols: []string{"hypercube.broadcast.v1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = socket.CloseNow() }()
	_, raw, err := socket.Read(ctx)
	if err != nil || string(raw) != "ready" {
		t.Fatal(string(raw), err)
	}
	select {
	case err = <-joined:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("framework handler did not join")
	}
}
