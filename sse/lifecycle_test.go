package sse

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
)

func TestSSELifetimeCancellationDuringOwnedWork(t *testing.T) {
	for _, phase := range []string{"authentication", "acknowledgment", "reconnect"} {
		t.Run(phase, func(t *testing.T) {
			f := testkit.NewFanout()
			o := policies()
			entered := make(chan struct{})
			ready := make(chan struct{}, 1)
			var opens atomic.Int32
			if phase == "authentication" {
				o.Authenticate = func(ctx context.Context, _ *http.Request) (Identity, error) {
					close(entered)
					<-ctx.Done()
					return Identity{}, ctx.Err()
				}
			}
			if phase == "acknowledgment" {
				f.BeforeChange = func(ctx context.Context, change testkit.Change) error {
					if change.Kind == "subscribe" {
						close(entered)
						<-ctx.Done()
						return ctx.Err()
					}
					return nil
				}
			}
			if phase == "reconnect" {
				f.BeforeOpen = func(ctx context.Context) error {
					if opens.Add(1) > 1 {
						close(entered)
						<-ctx.Done()
						return ctx.Err()
					}
					return nil
				}
			}
			o.OnHealth = func(_ context.Context, h Health) {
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
			life, cancel := context.WithCancel(t.Context())
			defer cancel()
			if err = g.Start(life); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				ctx, stop := context.WithTimeout(context.Background(), time.Second)
				defer stop()
				if err := g.Close(ctx); err != nil {
					t.Error(err)
				}
			})
			await(t, ready)
			writer := newWriter()
			_, done := serve(t, g, writer)
			if phase == "reconnect" {
				await(t, writer.frames)
				f.Latest().Fail(broadcast.ErrUnavailable)
				await(t, done)
			}
			await(t, entered)
			cancel()
			ctx, stop := context.WithTimeout(t.Context(), time.Second)
			defer stop()
			if err = g.Close(ctx); err != nil {
				t.Fatal(err)
			}
			await(t, done)
			if f.Closed.Load() != 0 {
				t.Fatal("closed borrowed fanout")
			}
		})
	}
}

func TestSSECloseAfterTimeoutContinuesJoining(t *testing.T) {
	f := testkit.NewFanout()
	o := policies()
	entered, release := make(chan struct{}), make(chan struct{})
	o.Authenticate = func(context.Context, *http.Request) (Identity, error) {
		close(entered)
		<-release
		return Identity{Subject: "trusted"}, nil
	}
	g := running(t, f, o)
	writer := newWriter()
	_, done := serve(t, g, writer)
	await(t, entered)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	err := g.Close(ctx)
	close(release)
	await(t, done)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("uncooperative callback was not retained: %v", err)
	}
	if err = g.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if writer.code == http.StatusOK || writer.code == 0 {
		t.Fatalf("canceled precommit returned implicit success: %d", writer.code)
	}
	// A stopped gateway must reject a detached finite probe as unavailable.
	response := httptest.NewRecorder()
	g.ServeHTTP(response, httptest.NewRequest("HEAD", "/events?channel=orders.42", nil))
	if response.Code != http.StatusServiceUnavailable {
		t.Fatal(response.Code)
	}
}
