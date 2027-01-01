package exampleapp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/appkey"

	"github.com/go-hypercube/hypercube-broadcast/examples/authenticated/internal/testdelivery"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	ws "github.com/go-hypercube/hypercube-broadcast/websocket"
)

func websocketApp(t *testing.T) *Application {
	t.Helper()
	notifications, protector, _ := testdelivery.Options(t)
	a, err := Open(t.Context(), Options{Notifications: notifications, JobPayloadEncryption: protector, DatabasePath: filepath.Join(t.TempDir(), "ws.sqlite"), Key: []byte(strings.Repeat("k", 32))})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	if err = a.Seed(t.Context(), "correct-example-password"); err != nil {
		t.Fatal(err)
	}
	return a
}

func bearerRequest(t *testing.T, a *Application) *http.Request {
	t.Helper()
	login, err := a.Login(t.Context(), "alice@example.test", "correct-example-password", true, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("GET", "http://example.test/broadcast/ws", nil)
	r.Header.Set("Authorization", "Bearer "+login.Tokens.AccessToken)
	return r
}

func TestMessagePermissionUsesTrustedUser(t *testing.T) {
	a := websocketApp(t)
	r := bearerRequest(t, a)
	id, err := a.Authenticate(t.Context(), r)
	if err != nil {
		t.Fatal(err)
	}
	request := ws.Request{ID: "1", Action: "chat.send", Data: []byte(`{"roomId":"7","text":"Hi","subject":"forged"}`)}
	if err = a.AuthorizeMessage(t.Context(), id, request); err != nil {
		t.Fatal(err)
	}
	if err = a.AuthorizeMessage(t.Context(), ws.Identity{Subject: BobID}, request); !errors.Is(err, ws.ErrForbidden) {
		t.Fatal("forged subject", err)
	}
	if err = a.SetActionPermission(t.Context(), AliceID, "room.7", false); err != nil {
		t.Fatal(err)
	}
	if err = a.AuthorizeMessage(t.Context(), id, request); !errors.Is(err, ws.ErrForbidden) {
		t.Fatal("permission cached", err)
	}
}

func TestChatHandlerPublishesDerivedChannel(t *testing.T) {
	a := websocketApp(t)
	id, err := a.Authenticate(t.Context(), bearerRequest(t, a))
	if err != nil {
		t.Fatal(err)
	}
	var published broadcast.Event
	pub, err := broadcast.NewService(broadcast.Options{Publisher: broadcast.PublisherFunc(func(_ context.Context, e broadcast.Event) error { published = e; return nil })})
	if err != nil {
		t.Fatal(err)
	}
	data, err := a.MessageHandler(pub).Handle(t.Context(), id, ws.Request{Action: "chat.send", Data: []byte(`{"roomId":"7","text":"Hi","subject":"forged","channel":"room.8"}`)})
	if err != nil || !json.Valid(data) {
		t.Fatal(string(data), err)
	}
	if published.Channel != "room.7" || published.Name != "chat.created" || !bytes.Contains(published.Data, []byte(AliceID)) || bytes.Contains(published.Data, []byte("forged")) {
		t.Fatal(published)
	}
	var sender string
	if err = a.DB.QueryRowContext(t.Context(), "SELECT (SELECT public_id FROM auth_users WHERE id=broadcast_example_messages.sender) FROM broadcast_example_messages").Scan(&sender); err != nil || sender != AliceID {
		t.Fatal(sender, err)
	}
}

func TestMessageCommitPublicationGap(t *testing.T) {
	a := websocketApp(t)
	id, err := a.Authenticate(t.Context(), bearerRequest(t, a))
	if err != nil {
		t.Fatal(err)
	}
	_, err = a.MessageHandler(broadcast.PublisherFunc(func(context.Context, broadcast.Event) error { return broadcast.ErrSubmissionUncertain })).Handle(t.Context(), id, ws.Request{Action: "chat.send", Data: []byte(`{"roomId":"7","text":"Hi"}`)})
	if err == nil {
		t.Fatal("commit/publication failure concealed")
	}
	var safe *ws.ClientError
	if errors.As(err, &safe) {
		t.Fatal("committed work mislabeled rejected")
	}
	var n int
	if err = a.DB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM broadcast_example_messages").Scan(&n); err != nil || n != 1 {
		t.Fatal(n, err)
	}
}

func TestTicketAtomicConsumeAcrossInstances(t *testing.T) {
	a := websocketApp(t)
	other, err := Open(t.Context(), a.Options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = other.Close() }()
	key := []byte(strings.Repeat("t", 32))
	first, err := a.NewTickets(key)
	if err != nil {
		t.Fatal(err)
	}
	second, err := other.NewTickets(key)
	if err != nil {
		t.Fatal(err)
	}
	r := bearerRequest(t, a)
	ticket, err := first.Issue(t.Context(), r, []string{"room.7"})
	if err != nil {
		t.Fatal(err)
	}
	var sealed []byte
	if err = a.DB.QueryRowContext(t.Context(), "SELECT sealed FROM broadcast_example_tickets").Scan(&sealed); err != nil || bytes.Contains(sealed, []byte(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))) {
		t.Fatal("plaintext bearer persisted", err)
	}
	var successes atomic.Int32
	start := make(chan struct{})
	var workers sync.WaitGroup
	for _, store := range []*Tickets{first, second} {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			if _, err := store.consume(t.Context(), ticket, "", "/broadcast/ws", []string{"room.7"}); err == nil {
				successes.Add(1)
			}
		}()
	}
	close(start)
	workers.Wait()
	if successes.Load() != 1 {
		t.Fatal(successes.Load())
	}
}

func TestTicketExpiryBindingAndCapacity(t *testing.T) {
	a := websocketApp(t)
	store, err := a.NewTickets([]byte(strings.Repeat("t", 32)))
	if err != nil {
		t.Fatal(err)
	}
	store.capacity = 1
	r := bearerRequest(t, a)
	ticket, err := store.Issue(t.Context(), r, []string{"room.7"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.Issue(t.Context(), r, []string{"room.7"}); !errors.Is(err, ErrTicketCapacity) {
		t.Fatal(err)
	}
	if _, err = store.consume(t.Context(), ticket, "", "/other", []string{"room.7"}); err == nil {
		t.Fatal("wrong audience")
	}
	if _, err = store.consume(t.Context(), ticket, "", "/broadcast/ws", []string{"room.7"}); err == nil {
		t.Fatal("replay")
	}
	ticket, err = store.Issue(t.Context(), r, []string{"room.7"})
	if err != nil {
		t.Fatal(err)
	}
	store.now = func() time.Time { return time.Now().Add(31 * time.Second) }
	if _, err = store.consume(t.Context(), ticket, "", "/broadcast/ws", []string{"room.7"}); err == nil {
		t.Fatal("expired ticket")
	}
	store.now = time.Now
	for _, tc := range []struct {
		origin   string
		channels []string
	}{{"http://foreign.test", []string{"room.7"}}, {"", []string{"room.8"}}} {
		ticket, err = store.Issue(t.Context(), r, []string{"room.7"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = store.consume(t.Context(), ticket, tc.origin, "/broadcast/ws", tc.channels); err == nil {
			t.Fatal("binding bypass")
		}
	}
}

func TestTicketRecheckRevalidatesBearer(t *testing.T) {
	a := websocketApp(t)
	store, err := a.NewTickets([]byte(strings.Repeat("t", 32)))
	if err != nil {
		t.Fatal(err)
	}
	r := bearerRequest(t, a)
	ticket, err := store.Issue(t.Context(), r, []string{"room.7"})
	if err != nil {
		t.Fatal(err)
	}
	handshake := httptest.NewRequest("GET", "http://example.test/broadcast/ws?channel=room.7", nil)
	handshake.Header.Set("Sec-WebSocket-Protocol", "hypercube.broadcast.v1, hypercube.ticket."+ticket)
	var called bool
	store.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		id, err := a.AuthenticateWebSocket(r.Context(), r)
		if err != nil {
			t.Error(err)
			return
		}
		if err = a.Revoke(r.Context(), id); err != nil {
			t.Error(err)
		}
		if _, err = a.AuthenticateWebSocket(r.Context(), r); !errors.Is(err, ws.ErrUnauthenticated) {
			t.Error("ticket cached principal", err)
		}
	})).ServeHTTP(httptest.NewRecorder(), handshake)
	if !called {
		t.Fatal("ticket not admitted")
	}
}

// TestTicketKeyRotation preserves an outstanding ticket after promoting the master.
func TestTicketKeyRotation(t *testing.T) {
	a := websocketApp(t)
	old := bytes.Repeat([]byte{5}, 32)
	fresh := bytes.Repeat([]byte{6}, 32)
	oldRing, err := appkey.New(old)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := oldRing.Derive("broadcast-tickets")
	if err != nil {
		t.Fatal(err)
	}
	first, err := a.NewKeyTickets(keys)
	if err != nil {
		t.Fatal(err)
	}
	ring, err := appkey.New(fresh, old)
	if err != nil {
		t.Fatal(err)
	}
	keys, err = ring.Derive("broadcast-tickets")
	if err != nil {
		t.Fatal(err)
	}
	second, err := a.NewKeyTickets(keys)
	if err != nil {
		t.Fatal(err)
	}
	ticket, err := first.Issue(t.Context(), bearerRequest(t, a), []string{"room.7"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = second.consume(t.Context(), ticket, "", "/broadcast/ws", []string{"room.7"}); err != nil {
		t.Fatal(err)
	}
	ticket, err = first.Issue(t.Context(), bearerRequest(t, a), []string{"room.7"})
	if err != nil {
		t.Fatal(err)
	}
	ring, err = appkey.New(fresh)
	if err != nil {
		t.Fatal(err)
	}
	keys, err = ring.Derive("broadcast-tickets")
	if err != nil {
		t.Fatal(err)
	}
	retired, err := a.NewKeyTickets(keys)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = retired.consume(t.Context(), ticket, "", "/broadcast/ws", []string{"room.7"}); err == nil {
		t.Fatal("retired key accepted")
	}
}
