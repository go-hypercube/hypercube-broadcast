package integration

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/app"
	"github.com/go-hypercube/go-hypercube/config"
	"github.com/go-hypercube/go-hypercube/database"
	"github.com/go-hypercube/go-hypercube/web"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
	memory "github.com/go-hypercube/hypercube-broadcast-memory"
	"github.com/go-hypercube/hypercube-broadcast/sse"
	sqlcache "github.com/go-hypercube/hypercube-cache-sql"
	memoryqueue "github.com/go-hypercube/hypercube-queue-memory"
	_ "github.com/mattn/go-sqlite3"
)

type settings map[string]string

func (s settings) Lookup(k string) (string, bool)  { v, ok := s[k]; return v, ok }
func (s settings) ReadString(k string) string      { return s[k] }
func (settings) ReadInt(string) (int64, error)     { return 0, config.ErrMissingKey }
func (settings) ReadFloat(string) (float64, error) { return 0, config.ErrMissingKey }

// probeWriter models deadline-capable native output. The framework supplies its
// own response/session/native callback wrappers around this actual writer.
type probeWriter struct {
	header http.Header
	mu     sync.Mutex
	body   bytes.Buffer
	frames chan string
}

func newProbeWriter() *probeWriter {
	return &probeWriter{header: make(http.Header), frames: make(chan string, 8)}
}
func (w *probeWriter) Header() http.Header { return w.header }
func (w *probeWriter) WriteHeader(int)     {}
func (w *probeWriter) Write(b []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.body.Write(b)
}

func (w *probeWriter) FlushError() error {
	w.mu.Lock()
	b := w.body.String()
	w.body.Reset()
	w.mu.Unlock()
	w.frames <- b
	return nil
}
func (*probeWriter) SetWriteDeadline(time.Time) error { return nil }
func wait[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(3 * time.Second):
		t.Fatal("barrier timed out")
		var zero T
		return zero
	}
}

func TestSSEExistingHypercubeWriters(t *testing.T) {
	for _, browser := range []bool{false, true} {
		name := "stateless"
		if browser {
			name = "browser_session_and_native_callback"
		}
		t.Run(name, func(t *testing.T) {
			db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "app.sqlite")+"?_journal_mode=WAL&_busy_timeout=5000")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			cache, err := sqlcache.New(db, sqlcache.SQLite)
			if err != nil {
				t.Fatal(err)
			}
			if err = cache.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			application, err := app.New(&app.Options{Config: settings{}, Database: db, DatabaseDialect: database.SQLite, Cache: cache, Queue: memoryqueue.New(), Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				if err := application.Shutdown(ctx); err != nil {
					t.Error(err)
				}
			}()
			fanout, err := memory.New(broadcast.FanoutOptions{Namespace: "wrappers"})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = fanout.Close(context.Background()) }()
			ready := make(chan struct{}, 1)
			o := sse.DefaultOptions()
			o.Authenticate = func(context.Context, *http.Request) (sse.Identity, error) {
				return sse.Identity{Subject: "trusted"}, nil
			}
			o.Authorize = func(context.Context, sse.Identity, string) error { return nil }
			o.OnHealth = func(_ context.Context, h sse.Health) {
				if h.State == sse.HealthConnected {
					ready <- struct{}{}
				}
			}
			gateway, err := sse.New(fanout, o)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = gateway.Close(context.Background()) }()
			if err = gateway.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			wait(t, ready)
			server := web.New(application, web.WithDevelopment(true), web.WithCSRFKey([]byte(strings.Repeat("k", 32))))
			routes := func(router *web.Router) {
				router.Middleware(web.FromMiddleware(func(next http.Handler) http.Handler {
					return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { next.ServeHTTP(w, r) })
				}))
				router.Get("/events", web.FromHTTP(gateway))
			}
			if browser {
				server.Web(routes)
			} else {
				server.API("", routes)
			}
			handler, err := server.Handler(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			w := newProbeWriter()
			done := make(chan struct{})
			go func() {
				defer close(done)
				handler.ServeHTTP(w, httptest.NewRequest("GET", "/events?channel=orders.42", nil).WithContext(ctx))
			}()
			defer func() { cancel(); wait(t, done) }()
			if frame := wait(t, w.frames); frame != "retry: 3000\n\nevent: stream.ready\ndata: {\"replay\":false}\n\n" {
				t.Fatalf("ready: %q", frame)
			}
			event := broadcast.Event{ID: "wrapper-event", Channel: "orders.42", Name: "changed", Time: time.Now().UTC(), Data: json.RawMessage(`{"ok":true}`)}
			if err = fanout.Publish(t.Context(), event); err != nil {
				t.Fatal(err)
			}
			if frame := wait(t, w.frames); !strings.HasPrefix(frame, "event: broadcast\nid: wrapper-event\n") {
				t.Fatalf("broadcast: %q", frame)
			}
			cancel()
			wait(t, done)
			if !browser && len(w.header.Values("Set-Cookie")) != 0 {
				t.Fatal("stateless stream created browser credentials")
			}
		})
	}
}
