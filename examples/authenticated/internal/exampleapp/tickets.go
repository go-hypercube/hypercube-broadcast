package exampleapp

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/go-hypercube/go-hypercube/appkey"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	ws "github.com/go-hypercube/hypercube-broadcast/websocket"
)

var (
	// ErrTicket exposes a fixed failure without ticket/credential diagnostics.
	ErrTicket = errors.New("example: invalid websocket ticket")
	// ErrTicketCapacity is finite live-credential admission pressure.
	ErrTicketCapacity = errors.New("example: websocket ticket capacity exhausted")
)

// Tickets borrows application SQL state. Every instance must configure the same
// explicit 32-byte sealing key; no default key is generated or persisted.
type (
	Tickets struct {
		application *Application
		aead        cipher.AEAD
		// keys selects retained ticket encryption keys.
		keys     appkey.Set
		now      func() time.Time
		capacity int
	}
	ticketBinding    struct{ Subject, Audience, Origin, Channels string }
	ticketCredential struct{ token, subject string }
	ticketContextKey struct{}
)

// NewKeyTickets constructs an exchange using application-derived rotating keys.
func (a *Application) NewKeyTickets(keys appkey.Set) (*Tickets, error) {
	if !keys.Valid() {
		return nil, ErrTicket
	}
	key, _ := keys.Key(keys.ActiveID())
	tickets, err := a.NewTickets(key)
	if err != nil {
		return nil, err
	}
	tickets.keys = keys
	return tickets, nil
}

// NewTickets constructs the application-owned exchange without background work.
func (a *Application) NewTickets(key []byte) (*Tickets, error) {
	if len(key) != 32 {
		return nil, ErrTicket
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, ErrTicket
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, ErrTicket
	}
	return &Tickets{application: a, aead: aead, now: time.Now, capacity: 1024}, nil
}

func canonicalChannels(channels []string) ([]string, string, error) {
	if len(channels) > 32 {
		return nil, "", ErrTicket
	}
	seen := map[string]bool{}
	for _, ch := range channels {
		if _, err := broadcast.ChannelTopic("validation", ch); err != nil {
			return nil, "", ErrTicket
		}
		seen[ch] = true
	}
	sorted := make([]string, 0, len(seen))
	for ch := range seen {
		sorted = append(sorted, ch)
	}
	sort.Strings(sorted)
	data, _ := json.Marshal(sorted)
	digest := sha256.Sum256(data)
	return sorted, hex.EncodeToString(digest[:]), nil
}

func (t *Tickets) aad(b ticketBinding) []byte {
	data, _ := json.Marshal(struct {
		Namespace string
		Binding   ticketBinding
	}{t.application.options.Namespace, b})
	return data
}

// Issue authenticates/authorizes every initial channel, seals the original
// bearer and transactionally expires/admit rows. Tickets live for30 seconds.
func (t *Tickets) Issue(parent context.Context, r *http.Request, channels []string) (string, error) {
	ctx, cancel := context.WithTimeout(parent, t.application.options.Timeout)
	defer cancel()
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return "", ErrTicket
	}
	parts := strings.Fields(values[0])
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return "", ErrTicket
	}
	id, err := t.application.Authenticate(ctx, r)
	if err != nil {
		return "", ErrTicket
	}
	ordered, digest, err := canonicalChannels(channels)
	if err != nil {
		return "", err
	}
	for _, ch := range ordered {
		if err = t.application.Authorize(ctx, id, ch); err != nil {
			return "", ErrTicket
		}
	}
	binding := ticketBinding{id.Subject, "/broadcast/ws", r.Header.Get("Origin"), digest}
	nonce := make([]byte, t.aead.NonceSize())
	if _, err = rand.Read(nonce); err != nil {
		return "", ErrTicket
	}
	sealed := t.aead.Seal(nonce, nonce, []byte(parts[1]), t.aad(binding))
	if t.keys.Valid() {
		id := t.keys.ActiveID()
		sealed = append(append([]byte{byte(len(id))}, []byte(id)...), sealed...)
	}
	opaque := make([]byte, 32)
	if _, err = rand.Read(opaque); err != nil {
		return "", ErrTicket
	}
	ticket := base64.RawURLEncoding.EncodeToString(opaque)
	lookup := sha256.Sum256([]byte(ticket))
	now := t.now()
	tx, err := t.application.DB.BeginTx(ctx, nil)
	if err != nil {
		return "", ErrTicket
	}
	defer func() { _ = tx.Rollback() }()
	namespace := t.application.options.Namespace
	if _, err = tx.ExecContext(ctx, "DELETE FROM broadcast_example_tickets WHERE namespace=? AND expires<=?", namespace, now.UnixMilli()); err != nil {
		return "", ErrTicket
	}
	var count int
	if err = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM broadcast_example_tickets WHERE namespace=?", namespace).Scan(&count); err != nil {
		return "", ErrTicket
	}
	if count >= t.capacity {
		return "", ErrTicketCapacity
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO broadcast_example_tickets(digest,namespace,sealed,expires,user_id,audience,origin,channels) VALUES(?,?,?,?,(SELECT id FROM auth_users WHERE public_id=?),?,?,?)", lookup[:], namespace, sealed, now.Add(30*time.Second).UnixMilli(), binding.Subject, binding.Audience, binding.Origin, binding.Channels); err != nil {
		return "", ErrTicket
	}
	if err = tx.Commit(); err != nil {
		return "", ErrTicket
	}
	return ticket, nil
}

func (t *Tickets) consume(parent context.Context, ticket, origin, path string, channels []string) (ticketCredential, error) {
	invalid := ticketCredential{}
	if len(ticket) != 43 {
		return invalid, ErrTicket
	}
	decoded, err := base64.RawURLEncoding.DecodeString(ticket)
	if err != nil || len(decoded) != 32 {
		return invalid, ErrTicket
	}
	_, digest, err := canonicalChannels(channels)
	if err != nil {
		return invalid, ErrTicket
	}
	ctx, cancel := context.WithTimeout(parent, t.application.options.Timeout)
	defer cancel()
	lookup := sha256.Sum256([]byte(ticket))
	namespace := t.application.options.Namespace
	tx, err := t.application.DB.BeginTx(ctx, nil)
	if err != nil {
		return invalid, ErrTicket
	}
	defer func() { _ = tx.Rollback() }()
	var binding ticketBinding
	var expires int64
	var sealed []byte
	if err = tx.QueryRowContext(ctx, "SELECT sealed,expires,(SELECT public_id FROM auth_users WHERE id=broadcast_example_tickets.user_id),audience,origin,channels FROM broadcast_example_tickets WHERE digest=? AND namespace=?", lookup[:], namespace).Scan(&sealed, &expires, &binding.Subject, &binding.Audience, &binding.Origin, &binding.Channels); err != nil {
		return invalid, ErrTicket
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM broadcast_example_tickets WHERE digest=? AND namespace=?", lookup[:], namespace); err != nil {
		return invalid, ErrTicket
	}
	if err = tx.Commit(); err != nil {
		return invalid, ErrTicket
	}
	// Even a failed binding consumes the opaque ticket. Concurrent redemption has
	// one transaction winner; reconnect must obtain a new exchange result.
	aead := t.aead
	if t.keys.Valid() {
		if len(sealed) < 1 {
			return invalid, ErrTicket
		}
		n := int(sealed[0])
		if n < 1 || n > 64 || len(sealed) < 1+n {
			return invalid, ErrTicket
		}
		key, ok := t.keys.Key(string(sealed[1 : 1+n]))
		if !ok {
			return invalid, ErrTicket
		}
		block, e := aes.NewCipher(key)
		if e != nil {
			return invalid, ErrTicket
		}
		aead, e = cipher.NewGCM(block)
		if e != nil {
			return invalid, ErrTicket
		}
		sealed = sealed[1+n:]
	}
	if expires <= t.now().UnixMilli() || binding.Origin != origin || binding.Audience != path || binding.Channels != digest || len(sealed) < aead.NonceSize() {
		return invalid, ErrTicket
	}
	token, err := aead.Open(nil, sealed[:aead.NonceSize()], sealed[aead.NonceSize():], t.aad(binding))
	if err != nil {
		return invalid, ErrTicket
	}
	return ticketCredential{string(token), binding.Subject}, nil
}

// AuthenticateWebSocket revalidates the original authoritative credential on
// every admission, command and configured recheck; ticket consumption is not auth.
func (a *Application) AuthenticateWebSocket(ctx context.Context, r *http.Request) (ws.Identity, error) {
	ref, ok := r.Context().Value(ticketContextKey{}).(ticketCredential)
	if !ok {
		return a.Authenticate(ctx, r)
	}
	cloned := r.Clone(ctx)
	cloned.Header = r.Header.Clone()
	cloned.Header.Set("Authorization", "Bearer "+ref.token)
	id, err := a.Authenticate(ctx, cloned)
	if err != nil {
		return ws.Identity{}, err
	}
	if id.Subject != ref.subject {
		return ws.Identity{}, ws.ErrUnauthenticated
	}
	return id, nil
}

// Wrap redeems browser ticket offers once, without URL credentials or echoing
// the ticket protocol. HEAD and native cookie/header clients use normal auth.
func (t *Tickets) Wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			next.ServeHTTP(w, r)
			return
		}
		ticket := ""
		protocols := []string{}
		for _, line := range r.Header.Values("Sec-WebSocket-Protocol") {
			for _, raw := range strings.Split(line, ",") {
				p := strings.TrimSpace(raw)
				if strings.HasPrefix(p, "hypercube.ticket.") {
					if ticket != "" {
						http.Error(w, "Unauthorized", http.StatusUnauthorized)
						return
					}
					ticket = strings.TrimPrefix(p, "hypercube.ticket.")
				} else {
					protocols = append(protocols, p)
				}
			}
		}
		if ticket == "" {
			next.ServeHTTP(w, r)
			return
		}
		if r.Header.Get("Authorization") != "" {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}
		if len(r.URL.RawQuery) > 8192 {
			http.Error(w, "Bad Request", http.StatusBadRequest)
			return
		}
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			http.Error(w, "Bad Request", http.StatusBadRequest)
			return
		}
		ref, err := t.consume(r.Context(), ticket, r.Header.Get("Origin"), r.URL.Path, query["channel"])
		if err != nil {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}
		request := r.Clone(context.WithValue(r.Context(), ticketContextKey{}, ref))
		request.Header = r.Header.Clone()
		request.Header.Set("Sec-WebSocket-Protocol", strings.Join(protocols, ", "))
		next.ServeHTTP(w, request)
	})
}

// Handler is the finite POST exchange mounted at /broadcast/ws-ticket.
func (t *Tickets) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !t.application.post(w, r) {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), t.application.options.Timeout)
		defer cancel()
		var input struct {
			Channels []string `json:"channels"`
		}
		if !readJSON(w, r, &input) {
			return
		}
		ticket, err := t.Issue(ctx, r, input.Channels)
		if err != nil {
			status := 401
			if errors.Is(err, ErrTicketCapacity) {
				status = 429
				w.Header().Set("Retry-After", "30")
			}
			http.Error(w, http.StatusText(status), status)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(struct {
			Ticket    string `json:"ticket"`
			ExpiresIn int    `json:"expiresIn"`
		}{ticket, 30})
	})
}
