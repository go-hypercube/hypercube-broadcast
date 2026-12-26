package integration

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/examples/authenticated/internal/exampleapp"
	"github.com/go-hypercube/hypercube-broadcast/sse"
)

// signalWriter models a deadline-capable peer; entered and interrupted provide
// deterministic blocked-write barriers. It never retains caller payloads.
type signalWriter struct {
	header    http.Header
	mode      string
	once      sync.Once
	released  chan struct{}
	ready     chan struct{}
	readyOnce sync.Once
	event     chan struct{}
	eventOnce sync.Once
}

func (w *signalWriter) Header() http.Header { return w.header }
func (*signalWriter) WriteHeader(int)       {}
func (w *signalWriter) Write(b []byte) (int, error) {
	if w.mode == "blocked" {
		fmt.Println("signal-ready")
		<-w.released
		return 0, os.ErrDeadlineExceeded
	}
	if bytes.Contains(b, []byte("event: broadcast")) {
		w.eventOnce.Do(func() { close(w.event) })
	}
	return len(b), nil
}
func (w *signalWriter) FlushError() error { w.readyOnce.Do(func() { close(w.ready) }); return nil }
func (w *signalWriter) SetWriteDeadline(deadline time.Time) error {
	if !deadline.IsZero() && !deadline.After(time.Now()) {
		w.once.Do(func() { close(w.released) })
	}
	return nil
}

// TestSSESignalChild is run only in a child process. The request intentionally
// remains independent of the signal context, like core's HTTP drain behavior.
func TestSSESignalChild(t *testing.T) {
	mode := os.Getenv("HYPERCUBE_SSE_SIGNAL_CHILD")
	if mode == "" {
		return
	}
	life, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	fanout, err := exampleapp.Memory("signal-child")
	if err != nil {
		t.Fatal(err)
	}
	options := lifecycleOptions()
	options.WriteTimeout = time.Hour
	options.HeartbeatInterval = time.Hour
	gateway, err := sse.New(fanout, options)
	if err != nil {
		t.Fatal(err)
	}
	if err = gateway.Start(life); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for gateway.Health().State != sse.HealthConnected {
		select {
		case <-ctx.Done():
			t.Fatal("gateway readiness")
		case <-time.After(time.Millisecond):
		}
	}
	writer := &signalWriter{header: make(http.Header), mode: mode, released: make(chan struct{}), ready: make(chan struct{}), event: make(chan struct{})}
	done := make(chan struct{})
	go func() {
		defer close(done)
		gateway.ServeHTTP(writer, httptest.NewRequest("GET", "http://local/broadcast/events?channel=orders.42", nil))
	}()
	if mode != "blocked" {
		wait(t, writer.ready)
		if mode == "active" {
			service, err := broadcast.NewService(broadcast.Options{Publisher: fanout})
			if err != nil {
				t.Fatal(err)
			}
			if err = service.Publish(ctx, broadcast.Event{Channel: "orders.42", Name: "changed", Data: []byte(`{}`)}); err != nil {
				t.Fatal(err)
			}
			wait(t, writer.event)
		}
		fmt.Println("signal-ready")
	}
	<-life.Done()
	join, finish := context.WithTimeout(context.Background(), 3*time.Second)
	defer finish()
	if err = gateway.Close(join); err != nil {
		t.Fatal(err)
	}
	wait(t, done)
	if err = fanout.Close(join); err != nil {
		t.Fatal(err)
	}
}

func TestSSESIGTERMActiveIdleBlocked(t *testing.T) {
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"active", "idle", "blocked"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, binary, "-test.run=^TestSSESignalChild$", "-test.timeout=10s")
			cmd.Env = append(os.Environ(), "HYPERCUBE_SSE_SIGNAL_CHILD="+mode)
			diagnostic := &childOutput{}
			cmd.Stderr = diagnostic
			pipe, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = pipe.Close() }()
			if err = cmd.Start(); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			waited := false
			scanner := bufio.NewScanner(pipe)
			scanner.Buffer(make([]byte, 1024), 8192)
			ready := make(chan bool, 1)
			scanned := make(chan struct{})
			t.Cleanup(func() {
				_ = cmd.Process.Kill()
				_ = pipe.Close()
				<-scanned
				if !waited {
					if err := <-done; err != nil {
						t.Logf("child cleanup: %v", err)
					}
				}
			})
			go func() {
				defer close(scanned)
				for scanner.Scan() {
					if strings.TrimSpace(scanner.Text()) == "signal-ready" {
						ready <- true
						return
					}
				}
				ready <- false
			}()
			select {
			case ok := <-ready:
				if !ok {
					t.Fatal("child never reached signal barrier")
				}
			case <-ctx.Done():
				_ = pipe.Close()
				<-scanned
				t.Fatal("signal barrier timed out")
			}
			<-scanned
			if err = cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			select {
			case err = <-done:
				waited = true
				if err != nil && !errors.Is(err, context.Canceled) {
					t.Fatalf("signal child failed: %v %s", err, diagnostic.String())
				}
			case <-ctx.Done():
				t.Fatal("signal shutdown did not join")
			}
		})
	}
}
