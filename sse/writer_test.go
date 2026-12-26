package sse

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
)

// observedWriter has real interruption barriers; tests never race handler data.
type observedWriter struct {
	header          http.Header
	mu              sync.Mutex
	body            bytes.Buffer
	code            int
	frames          chan string
	block           atomic.Bool
	where           string
	entered         chan struct{}
	interrupted     chan struct{}
	once            sync.Once
	deadlineEntered chan struct{}
	deadlineRelease chan struct{}
	deadlineOnce    sync.Once
	retired         atomic.Bool
	late            atomic.Bool
	deadlines       []time.Time
	idle            chan struct{}
	zeroDeadlines   int
	currentDeadline time.Time
}

func newWriter() *observedWriter {
	return &observedWriter{header: make(http.Header), frames: make(chan string, 64), entered: make(chan struct{}), interrupted: make(chan struct{}), idle: make(chan struct{})}
}
func (w *observedWriter) Header() http.Header  { return w.header }
func (w *observedWriter) WriteHeader(code int) { w.mu.Lock(); w.code = code; w.mu.Unlock() }
func (w *observedWriter) wait(where string) {
	if w.block.Load() && w.where == where {
		w.once.Do(func() { close(w.entered) })

		w.mu.Lock()
		deadline := w.currentDeadline
		w.mu.Unlock()
		if deadline.IsZero() {
			<-w.interrupted
		} else {
			timer := time.NewTimer(time.Until(deadline))
			defer timer.Stop()
			select {
			case <-w.interrupted:
			case <-timer.C:
			}
		}

	}
}

func (w *observedWriter) Write(b []byte) (int, error) {
	w.wait("write")
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.currentDeadline.IsZero() && !time.Now().Before(w.currentDeadline) {
		return 0, os.ErrDeadlineExceeded
	}
	return w.body.Write(b)
}

func (w *observedWriter) FlushError() error {
	w.wait("flush")
	w.mu.Lock()
	if !w.currentDeadline.IsZero() && !time.Now().Before(w.currentDeadline) {
		w.mu.Unlock()
		return os.ErrDeadlineExceeded
	}
	b := w.body.String()
	w.body.Reset()
	w.mu.Unlock()
	select {
	case w.frames <- b:
	default:
	}
	return nil
}

func (w *observedWriter) SetWriteDeadline(deadline time.Time) error {
	if w.retired.Load() {
		w.late.Store(true)
	}
	w.mu.Lock()
	w.deadlines = append(w.deadlines, deadline)
	w.currentDeadline = deadline
	if deadline.IsZero() {
		w.zeroDeadlines++
		if w.zeroDeadlines == 2 {
			close(w.idle)
		}
	}
	w.mu.Unlock()
	if !deadline.IsZero() && !deadline.After(time.Now()) {
		if w.deadlineEntered != nil {
			w.deadlineOnce.Do(func() { close(w.deadlineEntered) })
			<-w.deadlineRelease
		}
		select {
		case <-w.interrupted:
		default:
			close(w.interrupted)
		}
	}
	return nil
}

func await[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(2 * time.Second):
		t.Fatal("barrier timed out")
		var zero T
		return zero
	}
}

func serve(t *testing.T, g *Gateway, w http.ResponseWriter) (context.CancelFunc, <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	r := httptest.NewRequest("GET", "http://example.test/events?channel=orders.42", nil).WithContext(ctx)
	done := make(chan struct{})
	go func() { defer close(done); g.ServeHTTP(w, r) }()
	t.Cleanup(func() { cancel(); await(t, done) })
	return cancel, done
}

func TestSSEUnsupportedWriter(t *testing.T) {
	f := testkit.NewFanout()
	g := running(t, f, policies())
	w := httptest.NewRecorder()
	g.ServeHTTP(w, httptest.NewRequest("GET", "/events?channel=one", nil))
	if w.Code != 500 || w.Header().Get("Content-Type") == "text/event-stream; charset=utf-8" {
		t.Fatalf("%d %v", w.Code, w.Header())
	}
	_, err := newStreamWriter(httptest.NewRecorder(), t.Context(), time.Second, time.Now().Add(time.Hour))
	if !errors.Is(err, ErrUnsupportedWriter) || !errors.Is(err, http.ErrNotSupported) {
		t.Fatal(err)
	}
}

type unwrapWriter struct{ http.ResponseWriter }

func (w unwrapWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func TestSSEWrappedWriter(t *testing.T) {
	g := running(t, testkit.NewFanout(), policies())
	w := newWriter()
	cancel, done := serve(t, g, unwrapWriter{w})
	frame := await(t, w.frames)
	if frame != "retry: 3000\n\nevent: stream.ready\ndata: {\"replay\":false}\n\n" {
		t.Fatal(frame)
	}
	cancel()
	await(t, done)
}

func TestSSEReadyBeforeBroadcast(t *testing.T) {
	f := testkit.NewFanout()
	f.Manual.Store(true)
	g := running(t, f, policies())
	w := newWriter()
	cancel, done := serve(t, g, w)
	change := await(t, f.Changes)
	select {
	case frame := <-w.frames:
		t.Fatalf("ready before ACK: %q", frame)
	default:
	}
	change.Reply <- nil
	frame := await(t, w.frames)
	if frame != "retry: 3000\n\nevent: stream.ready\ndata: {\"replay\":false}\n\n" {
		t.Fatal(frame)
	}
	if err := f.Publish(t.Context(), event()); err != nil {
		t.Fatal(err)
	}
	frame = await(t, w.frames)
	want, err := broadcastFrame(event(), 65536)
	if err != nil || frame != string(want) {
		t.Fatalf("%q %v", frame, err)
	}
	f.Manual.Store(false)
	cancel()
	await(t, done)
}
func TestSSEBlockedWriteCancellation(t *testing.T) { testBlocked(t, "write", false) }
func TestSSEBlockedFlushCancellation(t *testing.T) { testBlocked(t, "flush", false) }
func TestSSEDeadlineCallbackJoined(t *testing.T)   { testBlocked(t, "write", true) }
func testBlocked(t *testing.T, where string, join bool) {
	t.Helper()
	f := testkit.NewFanout()
	g := running(t, f, policies())
	w := newWriter()
	w.where = where
	if join {
		w.deadlineEntered = make(chan struct{})
		w.deadlineRelease = make(chan struct{})
	}
	cancel, done := serve(t, g, w)
	await(t, w.frames)
	w.block.Store(true)
	if err := f.Publish(t.Context(), event()); err != nil {
		t.Fatal(err)
	}
	await(t, w.entered)
	cancel()
	if join {
		await(t, w.deadlineEntered)
		select {
		case <-done:
			t.Fatal("returned with live deadline callback")
		default:
		}
		close(w.deadlineRelease)
	}
	await(t, done)
	w.retired.Store(true)
	if err := g.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if w.late.Load() {
		t.Fatal("deadline callback after return")
	}
}

func TestSSEIdleClearsServerDeadline(t *testing.T) {
	g := running(t, testkit.NewFanout(), policies())
	w := newWriter()
	cancel, done := serve(t, g, w)
	await(t, w.frames)
	await(t, w.idle)
	cancel()
	await(t, done)
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.deadlines) < 3 || !w.deadlines[0].IsZero() || !w.deadlines[2].IsZero() {
		t.Fatal(w.deadlines)
	}
}

// A flush error must propagate, even when Write itself succeeds.
type failedFlush struct{ *observedWriter }

func (failedFlush) FlushError() error { return io.ErrClosedPipe }
func TestSSEFlushError(t *testing.T) {
	w := failedFlush{newWriter()}
	s, err := newStreamWriter(w, t.Context(), time.Second, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if err = s.write([]byte("frame")); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
}

func TestSSETerminalDeadlineRestoration(t *testing.T) {
	w := newWriter()
	writer, err := newStreamWriter(w, t.Context(), time.Second, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	writer.interrupt()
	if err = writer.write([]byte("data: stale\n\n")); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err = writer.final(t.Context(), controlFrame("stream.reset", "backend_unavailable")); err != nil {
		t.Fatal(err)
	}
	if got := await(t, w.frames); got != "event: stream.reset\ndata: {\"reason\":\"backend_unavailable\"}\n\n" {
		t.Fatal(got)
	}
}

type setupFailureWriter struct {
	*observedWriter
	failed atomic.Bool
}

func (w *setupFailureWriter) SetWriteDeadline(d time.Time) error {
	if !d.IsZero() && d.After(time.Now()) && !w.failed.Swap(true) {
		return io.ErrClosedPipe
	}
	return w.observedWriter.SetWriteDeadline(d)
}

func TestSSEPrecommitWriteFailure(t *testing.T) {
	g := running(t, testkit.NewFanout(), policies())
	w := &setupFailureWriter{observedWriter: newWriter()}
	g.ServeHTTP(w, httptest.NewRequest("GET", "/events?channel=orders.42", nil))
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.code != 503 || w.header.Get("Content-Type") == "text/event-stream; charset=utf-8" || w.body.String() != "Service Unavailable\n" {
		t.Fatalf("code=%d headers=%v body=%q", w.code, w.header, w.body.String())
	}
}

type cyclicWriter struct{ *httptest.ResponseRecorder }

func (w *cyclicWriter) Unwrap() http.ResponseWriter { return w }
func TestSSECyclicWriterRejected(t *testing.T) {
	_, err := newStreamWriter(&cyclicWriter{httptest.NewRecorder()}, t.Context(), time.Second, time.Now().Add(time.Hour))
	if !errors.Is(err, ErrUnsupportedWriter) {
		t.Fatal(err)
	}
}

type terminalBlockingWriter struct {
	*observedWriter
	finalEntered, finalRelease chan struct{}
	finalStarted               atomic.Bool
	release                    sync.Once
	prefix                     string
}

func (w *terminalBlockingWriter) Write(frame []byte) (int, error) {
	prefix := w.prefix
	if prefix == "" {
		prefix = "event: stream.reset"
	}
	if bytes.HasPrefix(frame, []byte(prefix)) {
		w.finalStarted.Store(true)
		close(w.finalEntered)
		<-w.finalRelease
	}
	return w.observedWriter.Write(frame)
}

func (w *terminalBlockingWriter) SetWriteDeadline(deadline time.Time) error {
	if !deadline.IsZero() && !deadline.After(time.Now()) && w.finalStarted.Load() {
		w.release.Do(func() { close(w.finalRelease) })
	}
	return w.observedWriter.SetWriteDeadline(deadline)
}

func TestSSETerminalWriteInterruptedByClose(t *testing.T) {
	f := testkit.NewFanout()
	g := running(t, f, policies())
	w := &terminalBlockingWriter{observedWriter: newWriter(), finalEntered: make(chan struct{}), finalRelease: make(chan struct{})}
	_, done := serve(t, g, w)
	await(t, w.frames)
	f.Latest().Fail(broadcast.ErrUnavailable)
	await(t, w.finalEntered)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	err := g.Close(ctx)
	w.release.Do(func() { close(w.finalRelease) })
	await(t, done)
	if err != nil {
		t.Fatalf("Close could not interrupt a terminal control write: %v", err)
	}
}

type precommitBlockingWriter struct {
	*terminalBlockingWriter
	failed atomic.Bool
}

func (w *precommitBlockingWriter) SetWriteDeadline(deadline time.Time) error {
	if !deadline.IsZero() && deadline.After(time.Now()) && !w.failed.Swap(true) {
		return io.ErrClosedPipe
	}
	return w.terminalBlockingWriter.SetWriteDeadline(deadline)
}

func TestSSEPrecommitWriteInterruptedByClose(t *testing.T) {
	f := testkit.NewFanout()
	g := running(t, f, policies())
	base := &terminalBlockingWriter{observedWriter: newWriter(), finalEntered: make(chan struct{}), finalRelease: make(chan struct{}), prefix: "Service Unavailable"}
	w := &precommitBlockingWriter{terminalBlockingWriter: base}
	_, done := serve(t, g, w)
	await(t, w.finalEntered)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	err := g.Close(ctx)
	w.release.Do(func() { close(w.finalRelease) })
	await(t, done)
	if err != nil {
		t.Fatalf("Close could not interrupt a precommit response: %v", err)
	}
}

// HTTP/2 may permanently terminate a stream once its write deadline expires.
// Idle cancellation must not expire a healthy writer before its reset attempt.
type nonextendableWriter struct {
	*observedWriter
	expired atomic.Bool
}

func (w *nonextendableWriter) SetWriteDeadline(deadline time.Time) error {
	if !deadline.IsZero() && !deadline.After(time.Now()) {
		w.expired.Store(true)
	}
	if w.expired.Load() && !deadline.IsZero() && deadline.After(time.Now()) {
		return os.ErrDeadlineExceeded
	}
	return w.observedWriter.SetWriteDeadline(deadline)
}

func TestSSEIdleCancellationPreservesTerminalWrite(t *testing.T) {
	f := testkit.NewFanout()
	g := running(t, f, policies())
	w := &nonextendableWriter{observedWriter: newWriter()}
	_, done := serve(t, g, w)
	await(t, w.frames)
	await(t, w.idle)
	f.Latest().Fail(broadcast.ErrUnavailable)
	expectControl(t, w.observedWriter, "stream.reset", "backend_unavailable")
	await(t, done)
	if w.expired.Load() {
		t.Fatal("idle cancellation expired the HTTP writer")
	}
}

// deadlineFenceWriter pauses setup, while the engine can invalidate its session.
type deadlineFenceWriter struct {
	*observedWriter
	at, calls        int
	entered, release chan struct{}
}

func (w *deadlineFenceWriter) SetWriteDeadline(d time.Time) error {
	if !d.IsZero() && d.After(time.Now()) {
		w.calls++
		if w.calls == w.at {
			close(w.entered)
			<-w.release
		}
	}
	return w.observedWriter.SetWriteDeadline(d)
}

func TestSSEGenerationInvalidatedDuringDeadlineSetup(t *testing.T) {
	for _, at := range []int{1, 2} {
		t.Run(fmt.Sprint(at), func(t *testing.T) {
			f := testkit.NewFanout()
			o := policies()
			o.ReconnectMinDelay = time.Second
			o.ReconnectMaxDelay = time.Second
			g := running(t, f, o)
			w := &deadlineFenceWriter{observedWriter: newWriter(), at: at, entered: make(chan struct{}), release: make(chan struct{})}
			_, done := serve(t, g, w)
			if at == 2 {
				await(t, w.frames)
				if err := f.Publish(t.Context(), event()); err != nil {
					t.Fatal(err)
				}
			}
			await(t, w.entered)
			f.Latest().Fail(broadcast.ErrUnavailable)
			deadline := time.NewTimer(time.Second)
			defer deadline.Stop()
			for g.Health().State != HealthReconnecting {
				select {
				case <-deadline.C:
					close(w.release)
					t.Fatal("invalidation did not reach health")
				case <-time.After(time.Millisecond):
				}
			}
			close(w.release)
			await(t, done)
			w.mu.Lock()
			body := w.body.String()
			code := w.code
			w.mu.Unlock()
			if at == 1 && code != http.StatusServiceUnavailable {
				t.Errorf("stale ready committed status=%d body=%s", code, body)
			}
			for {
				select {
				case frame := <-w.frames:
					if strings.Contains(frame, "event: broadcast") || at == 1 && strings.Contains(frame, "event: stream.ready") {
						t.Errorf("stale frame=%s", frame)
					}
				default:
					return
				}
			}
		})
	}
}

type permanentDeadlineFailure struct{ *observedWriter }

func (w *permanentDeadlineFailure) SetWriteDeadline(d time.Time) error {
	if !d.IsZero() {
		return errors.New("deadline setup failed")
	}
	return w.observedWriter.SetWriteDeadline(d)
}

func TestSSEPermanentDeadlineFailureCommitsFailureStatus(t *testing.T) {
	g := running(t, testkit.NewFanout(), policies())
	w := &permanentDeadlineFailure{newWriter()}
	g.ServeHTTP(w, httptest.NewRequest("GET", "/events?channel=orders.42", nil))
	if w.code != http.StatusServiceUnavailable {
		t.Fatalf("implicit successful status=%d", w.code)
	}
}

func TestSSETerminalWriteRetainsCapacity(t *testing.T) {
	for _, global := range []bool{true, false} {
		t.Run(fmt.Sprint(global), func(t *testing.T) {
			f := testkit.NewFanout()
			o := policies()
			o.MaxConnections = 2
			o.MaxConnectionsPerIdentity = 1
			if global {
				o.MaxConnections = 1
			}
			var revoked atomic.Bool
			o.Authenticate = func(_ context.Context, r *http.Request) (Identity, error) {
				if r.Header.Get("Revoke") == "yes" && revoked.Load() {
					return Identity{}, ErrUnauthenticated
				}
				return Identity{Subject: "trusted"}, nil
			}
			g := running(t, f, o)
			w := &terminalBlockingWriter{observedWriter: newWriter(), prefix: "event: stream.end", finalEntered: make(chan struct{}), finalRelease: make(chan struct{})}
			req := httptest.NewRequest("GET", "/events?channel=orders.42", nil)
			req.Header.Set("Revoke", "yes")
			done := make(chan struct{})
			go func() { defer close(done); g.ServeHTTP(w, req) }()
			await(t, w.frames)
			revoked.Store(true)
			if err := f.Publish(t.Context(), event()); err != nil {
				t.Fatal(err)
			}
			await(t, w.finalEntered)
			response := probe(t, g, "HEAD", "/events?channel=orders.42", "")
			w.release.Do(func() { close(w.finalRelease) })
			await(t, done)
			if response.Code != http.StatusServiceUnavailable {
				t.Fatalf("terminal handler released capacity early: %d", response.Code)
			}
		})
	}
}
