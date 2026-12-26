package integration

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	sdk "github.com/coder/websocket"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
	memory "github.com/go-hypercube/hypercube-broadcast-memory"
	ws "github.com/go-hypercube/hypercube-broadcast/websocket"
)

func TestWebSocketCookieNativeBearerAndBrowserTicket(t *testing.T) {
	a := authApp(t)
	f, err := memory.New(broadcast.FanoutOptions{Namespace: "ws-auth"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close(context.Background()) }()
	service, err := broadcast.NewService(broadcast.Options{Publisher: f})
	if err != nil {
		t.Fatal(err)
	}
	ready := make(chan struct{}, 1)
	o := ws.DefaultOptions()
	o.Authenticate = a.AuthenticateWebSocket
	o.Authorize = a.Authorize
	o.AuthorizeMessage = a.AuthorizeMessage
	o.Handler = a.MessageHandler(service)
	o.CloseTimeout = 50 * time.Millisecond
	o.OnHealth = func(_ context.Context, h ws.Health) {
		if h.State == ws.HealthConnected {
			select {
			case ready <- struct{}{}:
			default:
			}
		}
	}
	g, err := ws.New(f, o)
	if err != nil {
		t.Fatal(err)
	}
	life, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err = g.Start(life); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = g.Close(context.Background()) }()
	<-ready
	tickets, err := a.NewTickets([]byte(strings.Repeat("t", 32)))
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/broadcast/ws", tickets.Wrap(g))
	mux.Handle("/broadcast/ws-ticket", tickets.Handler())
	mux.Handle("/", a.Handler(service))
	s := httptest.NewServer(mux)
	defer s.Close()
	for _, mode := range []string{"cookie", "native_bearer", "browser_ticket"} {
		t.Run(mode, func(t *testing.T) {
			r := credential(t, a, mode != "cookie")
			headers := r.Header.Clone()
			protocols := []string{"hypercube.broadcast.v1"}
			if mode == "browser_ticket" {
				req, err := http.NewRequestWithContext(t.Context(), "POST", s.URL+"/broadcast/ws-ticket", strings.NewReader(`{"channels":["room.7"]}`))
				if err != nil {
					t.Fatal(err)
				}
				req.Header = headers.Clone()
				req.Header.Set("Content-Type", "application/json")
				response, err := s.Client().Do(req)
				if err != nil {
					t.Fatal(err)
				}
				raw, err := io.ReadAll(io.LimitReader(response.Body, 4096))
				_ = response.Body.Close()
				if err != nil || response.StatusCode != 200 || response.Header.Get("Cache-Control") != "no-store" {
					t.Fatal(response.StatusCode, err)
				}
				var exchange struct {
					Ticket string `json:"ticket"`
				}
				if json.Unmarshal(raw, &exchange) != nil || len(exchange.Ticket) != 43 {
					t.Fatal("invalid ticket exchange")
				}
				protocols = append(protocols, "hypercube.ticket."+exchange.Ticket)
				headers = http.Header{}
			}
			ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
			defer stop()
			socket, _, err := sdk.Dial(ctx, "ws"+strings.TrimPrefix(s.URL, "http")+"/broadcast/ws?channel=room.7", &sdk.DialOptions{Subprotocols: protocols, HTTPHeader: headers})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = socket.CloseNow() }()
			if socket.Subprotocol() != "hypercube.broadcast.v1" {
				t.Fatal("credential selected as subprotocol")
			}
			_, raw, err := socket.Read(ctx)
			if err != nil || !strings.Contains(string(raw), "stream.ready") {
				t.Fatal(string(raw), err)
			}
			if err = socket.Write(ctx, sdk.MessageText, []byte(`{"type":"request","id":"1","action":"chat.send","data":{"roomId":"7","text":"Hello","subject":"forged"}}`)); err != nil {
				t.Fatal(err)
			}
			seen := map[string]bool{}
			for len(seen) < 2 {
				_, raw, err = socket.Read(ctx)
				if err != nil {
					t.Fatal(err)
				}
				var frame struct {
					Type string `json:"type"`
				}
				if json.Unmarshal(raw, &frame) != nil {
					t.Fatal("invalid JSON")
				}
				seen[frame.Type] = true
				if strings.Contains(string(raw), "forged") {
					t.Fatal("client sender trusted")
				}
			}
			if !seen["result"] || !seen["broadcast"] {
				t.Fatal(seen)
			}
		})
	}
}

func TestWebSocketAndNativeBearerExecutables(t *testing.T) {
	endpoint := os.Getenv("BROADCAST_TEST_REDIS_ADDR")
	if endpoint == "" {
		t.Skip("BROADCAST_TEST_REDIS_ADDR not configured")
	}
	a := authApp(t)
	serverBinary := buildBinary(t, "websocket")
	nativeBinary := buildBinary(t, "websocket-bearer-client")
	p := startGateway(t, serverBinary, a, "redis", endpoint, "ws-executable-test", "", "")
	login, err := a.Login(t.Context(), "alice@example.test", "correct-example-password", true, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, nativeBinary, "-url", "ws://"+p.address+"/broadcast/ws?channel=room.7", "-room", "7", "-text", "Executable test")
	command.Env = append(os.Environ(), "BROADCAST_EXAMPLE_TOKEN="+login.Tokens.AccessToken)
	out := &childOutput{}
	command.Stdout = out
	command.Stderr = out
	if err = command.Run(); err != nil {
		t.Fatalf("native client: %v %s", err, out.String())
	}
	if !strings.Contains(out.String(), "request completed") {
		t.Fatal("native request did not complete")
	}
	var count int
	if err = a.DB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM broadcast_example_messages").Scan(&count); err != nil || count != 1 {
		t.Fatal(count, err)
	}
}
