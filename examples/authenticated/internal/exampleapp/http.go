package exampleapp

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"

	"github.com/go-hypercube/go-hypercube/web"
	auth "github.com/go-hypercube/hypercube-auth"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
	assets "github.com/go-hypercube/hypercube-broadcast/examples/authenticated"
	"github.com/go-hypercube/hypercube-broadcast/sse"
)

// Handler exposes finite JSON login/state/publication/self-revocation endpoints.
// Application mutations precede best-effort publication: no outbox or automatic
// retry closes that commit/publication gap. Streams still require a fresh check.
func (a *Application) Handler(publisher broadcast.Publisher) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/web/", http.FileServer(http.FS(assets.Files)))
	mux.Handle("/clients/", http.FileServer(http.FS(assets.Files)))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		http.Redirect(w, r, "/web/cookie.html", http.StatusFound)
	})
	mux.HandleFunc("/demo/login", func(w http.ResponseWriter, r *http.Request) {
		if !a.post(w, r) {
			return
		}
		var input struct {
			Email, Password string
			Bearer          bool
		}
		if !readJSON(w, r, &input) {
			return
		}
		ip, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			ip = r.RemoteAddr
		}
		login, err := a.Login(r.Context(), input.Email, input.Password, input.Bearer, ip)
		if err != nil {
			if errors.Is(err, auth.ErrUnauthenticated) || errors.Is(err, auth.ErrInvalidCredentials) {
				http.Error(w, "Unauthorized", http.StatusUnauthorized)
			} else if errors.Is(err, auth.ErrRateLimited) {
				w.Header().Set("Retry-After", "60")
				http.Error(w, "Too Many Requests", http.StatusTooManyRequests)
			} else {
				http.Error(w, "Service Unavailable", http.StatusServiceUnavailable)
			}
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		if login.Cookie != nil {
			login.Cookie.Secure = r.TLS != nil
			http.SetCookie(w, login.Cookie)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(struct {
			User   string          `json:"user"`
			Tokens *auth.TokenPair `json:"tokens,omitempty"`
		}{login.Principal.UserID, login.Tokens})
	})
	mux.HandleFunc("/demo/state", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" && r.Method != "HEAD" {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
			return
		}
		id, ok := a.httpIdentity(w, r)
		if !ok {
			return
		}
		channel := r.URL.Query().Get("channel")
		if err := a.Authorize(r.Context(), id, channel); err != nil {
			authorizationFailure(w, err)
			return
		}
		var revision int64
		err := a.DB.QueryRowContext(r.Context(), "SELECT revision FROM broadcast_example_state WHERE channel=?", channel).Scan(&revision)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			http.Error(w, "Service Unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		if r.Method == "GET" {
			_ = json.NewEncoder(w).Encode(struct {
				Channel  string `json:"channel"`
				Revision int64  `json:"revision"`
			}{channel, revision})
		}
	})
	mux.HandleFunc("/demo/publish", func(w http.ResponseWriter, r *http.Request) {
		if !a.post(w, r) {
			return
		}
		id, ok := a.httpIdentity(w, r)
		if !ok {
			return
		}
		var input struct {
			Channel string `json:"channel"`
		}
		if !readJSON(w, r, &input) {
			return
		}
		if err := a.Authorize(r.Context(), id, input.Channel); err != nil {
			authorizationFailure(w, err)
			return
		}
		if publisher == nil {
			http.Error(w, "Service Unavailable", http.StatusServiceUnavailable)
			return
		}
		if _, err := a.DB.ExecContext(r.Context(), "INSERT INTO broadcast_example_state(channel,revision) VALUES(?,1) ON CONFLICT(channel) DO UPDATE SET revision=revision+1", input.Channel); err != nil {
			http.Error(w, "Service Unavailable", http.StatusServiceUnavailable)
			return
		}
		if err := publisher.Publish(r.Context(), broadcast.Event{Channel: input.Channel, Name: "state.changed", Data: json.RawMessage(`{"changed":true}`)}); err != nil {
			http.Error(w, "Service Unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(204)
	})
	mux.HandleFunc("/demo/revoke", func(w http.ResponseWriter, r *http.Request) {
		if !a.post(w, r) {
			return
		}
		id, ok := a.httpIdentity(w, r)
		if !ok {
			return
		}
		if err := a.Revoke(r.Context(), id); err != nil {
			http.Error(w, "Service Unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(204)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), a.options.Timeout)
		defer cancel()
		mux.ServeHTTP(w, r.WithContext(ctx))
	})
}

// authorizationFailure preserves operational failures as retryable HTTP responses.
func authorizationFailure(w http.ResponseWriter, err error) {
	status := http.StatusServiceUnavailable
	if errors.Is(err, sse.ErrForbidden) {
		status = http.StatusForbidden
	}
	if errors.Is(err, sse.ErrUnauthenticated) {
		status = http.StatusUnauthorized
	}
	http.Error(w, http.StatusText(status), status)
}

func (a *Application) httpIdentity(w http.ResponseWriter, r *http.Request) (sse.Identity, bool) {
	id, err := a.Authenticate(r.Context(), r)
	if err != nil {
		status := 503
		if errors.Is(err, sse.ErrUnauthenticated) {
			status = 401
		} else if errors.Is(err, sse.ErrForbidden) {
			status = 403
		}
		http.Error(w, http.StatusText(status), status)
		return id, false
	}
	return id, true
}

func (a *Application) post(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != "POST" {
		w.Header().Set("Allow", "POST")
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return false
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	values := r.Header.Values("Origin")
	if len(values) > 1 || len(values) == 1 && values[0] != scheme+"://"+r.Host {
		http.Error(w, "Forbidden", http.StatusForbidden)
		return false
	}
	kind, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || kind != "application/json" {
		http.Error(w, "Unsupported Media Type", http.StatusUnsupportedMediaType)
		return false
	}
	return true
}

func readJSON(w http.ResponseWriter, r *http.Request, value any) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	decoder.DisallowUnknownFields()
	if decoder.Decode(value) != nil {
		http.Error(w, "Bad Request", http.StatusBadRequest)
		return false
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		http.Error(w, "Bad Request", http.StatusBadRequest)
		return false
	}
	return true
}

// attachRoutes keeps finite application endpoints in stateless framework scopes.
func attachRoutes(server *web.Server, handler http.Handler) {
	server.API("", func(r *web.Router) {
		r.Get("/", web.FromHTTP(handler))
		r.Get("/web/{path...}", web.FromHTTP(handler))
		r.Get("/clients/{path...}", web.FromHTTP(handler))
		r.Post("/demo/login", web.FromHTTP(handler))
		r.Get("/demo/state", web.FromHTTP(handler))
		r.Post("/demo/publish", web.FromHTTP(handler))
		r.Post("/demo/revoke", web.FromHTTP(handler))
	})
}
