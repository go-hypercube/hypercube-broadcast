package websocket

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	sdk "github.com/coder/websocket"
)

type wrappedWriter struct{ http.ResponseWriter }

func (w wrappedWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func TestSDKWriterUpgradeAndInterrupt(t *testing.T) {
	for _, mode := range []string{"read_cancel", "write_cancel", "raw_close"} {
		t.Run(mode, func(t *testing.T) { testSDKInterrupt(t, mode) })
	}
}

func testSDKInterrupt(t *testing.T, mode string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	joined := make(chan error, 1)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		adapter := &upgradeWriter{ResponseWriter: wrappedWriter{w}}
		c, err := sdk.Accept(adapter, r, &sdk.AcceptOptions{Subprotocols: []string{subprotocol}, CompressionMode: sdk.CompressionDisabled})
		if err != nil {
			joined <- err
			return
		}
		defer func() { _ = c.CloseNow() }()
		c.SetReadLimit(64)
		if err = c.Write(ctx, sdk.MessageText, []byte(`ready`)); err != nil {
			joined <- err
			return
		}
		readCtx, stop := context.WithCancel(ctx)
		defer stop()
		switch mode {
		case "read_cancel":
			stop()
			_, _, err = c.Read(readCtx)
		case "write_cancel":
			stop()
			err = c.Write(readCtx, sdk.MessageText, []byte("never"))
		case "raw_close":
			// Direct socket closure must interrupt an active SDK read even when the
			// SDK itself has already entered its bounded graceful-close path.
			done := make(chan error, 1)
			go func() { _, _, readErr := c.Read(readCtx); done <- readErr }()
			_ = adapter.raw.Close()
			select {
			case err = <-done:
			case <-ctx.Done():
				err = nil
			}
		}
		if err == nil {
			joined <- errors.New("interrupted operation succeeded")
			return
		}
		joined <- nil
	}))
	defer s.Close()
	c, _, err := sdk.Dial(ctx, "ws"+strings.TrimPrefix(s.URL, "http"), &sdk.DialOptions{Subprotocols: []string{subprotocol}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.CloseNow() }()
	if c.Subprotocol() != subprotocol {
		t.Fatal(c.Subprotocol())
	}
	_, raw, err := c.Read(ctx)
	if err != nil || string(raw) != "ready" {
		t.Fatal(string(raw), err)
	}
	select {
	case err = <-joined:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("handler failed to join")
	}
}
