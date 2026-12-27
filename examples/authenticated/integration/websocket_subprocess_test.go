package integration

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sdk "github.com/coder/websocket"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/examples/authenticated/internal/exampleapp"
)

type websocketWire struct {
	socket *sdk.Conn
	frames chan json.RawMessage
	done   chan struct{}
	cancel context.CancelFunc
	err    error
}

func (w *websocketWire) next(t *testing.T) map[string]json.RawMessage {
	t.Helper()
	select {
	case raw, ok := <-w.frames:
		if !ok {
			t.Fatal("socket ended before expected frame", w.err)
		}
		var value map[string]json.RawMessage
		if err := json.Unmarshal(raw, &value); err != nil {
			t.Fatal(err)
		}
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("WebSocket frame timed out")
	}
	return nil
}

func wsConnect(t *testing.T, address string, cookie *http.Cookie, channels []string, protocols ...string) *websocketWire {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	target := url.URL{Scheme: "ws", Host: address, Path: "/broadcast/ws"}
	q := target.Query()
	for _, ch := range channels {
		q.Add("channel", ch)
	}
	target.RawQuery = q.Encode()
	headers := http.Header{}
	if cookie != nil {
		headers.Set("Cookie", cookie.Name+"="+cookie.Value)
	}
	if len(protocols) == 0 {
		protocols = []string{"hypercube.broadcast.v1"}
	}
	var socket *sdk.Conn
	for {
		var response *http.Response
		var err error
		socket, response, err = sdk.Dial(ctx, target.String(), &sdk.DialOptions{Subprotocols: protocols, HTTPHeader: headers})
		if err == nil {
			break
		}
		if response != nil && response.Body != nil {
			_ = response.Body.Close()
		}
		if response == nil || response.StatusCode != 503 {
			cancel()
			t.Fatal("upgrade failed", err)
		}
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			cancel()
			t.Fatal("upgrade readiness", ctx.Err())
		}
	}
	socket.SetReadLimit(65536 + 8192)
	w := &websocketWire{socket: socket, frames: make(chan json.RawMessage, 64), done: make(chan struct{}), cancel: cancel}
	go func() {
		defer close(w.done)
		defer close(w.frames)
		for {
			_, raw, err := socket.Read(ctx)
			if err != nil {
				w.err = err
				return
			}
			select {
			case w.frames <- raw:
			case <-ctx.Done():
				return
			default:
				w.err = fmt.Errorf("bounded test peer overflow")
				_ = socket.CloseNow()
				return
			}
		}
	}()
	t.Cleanup(func() { cancel(); _ = socket.CloseNow(); <-w.done })
	if frame := w.next(t); string(frame["type"]) != `"stream.ready"` {
		t.Fatal(frame)
	}
	return w
}

func wsSend(t *testing.T, w *websocketWire, raw string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := w.socket.Write(ctx, sdk.MessageText, []byte(raw)); err != nil {
		t.Fatal(err)
	}
}

func eventFrame(t *testing.T, w *websocketWire, id string) {
	t.Helper()
	frame := w.next(t)
	var event broadcast.Event
	if string(frame["type"]) != `"broadcast"` || json.Unmarshal(frame["event"], &event) != nil || event.ID != id {
		t.Fatal("unexpected event/isolation leak", frame)
	}
}

func channelStream(t *testing.T, address string, cookie *http.Cookie, channel string) *wireStream {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	t.Cleanup(cancel)
	request, err := http.NewRequestWithContext(ctx, "GET", "http://"+address+"/broadcast/events?channel="+url.QueryEscape(channel), nil)
	if err != nil {
		t.Fatal(err)
	}
	request.AddCookie(cookie)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != 200 {
		_ = response.Body.Close()
		t.Fatal(response.StatusCode)
	}
	t.Cleanup(func() { _ = response.Body.Close() })
	scanner := bufio.NewScanner(response.Body)
	scanner.Buffer(make([]byte, 1024), 65536+512)
	stream := &wireStream{response.Body, scanner}
	if stream.next(t).kind != "stream.ready" {
		t.Fatal("SSE not ready")
	}
	return stream
}

func workerChannel(t *testing.T, binary string, a *exampleapp.Application, driver, endpoint, namespace, user, password, id, channel string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, binary, "--driver", driver, "--endpoint", endpoint, "--namespace", namespace, "--id", id, "--channel", channel, "--data", `{"changed":true}`)
	command.Env = childEnv(t, a.Options().Key, user, password)
	output := &childOutput{}
	command.Stdout = output
	command.Stderr = output
	if err := command.Run(); err != nil {
		t.Fatal("publisher process", err, output.String())
	}
}

// Two independent gateway processes and one separate publication process per
// shared backend. B runs the optional plugin with both transports enabled.
func TestWebSocketCrossProcessAndMixedRealBackends(t *testing.T) {
	gateway, plugin, worker := buildBinary(t, "websocket"), buildBinary(t, "plugin"), buildBinary(t, "worker")
	for _, item := range []struct{ driver, key, endpoint string }{{"redis", "BROADCAST_TEST_REDIS_ADDR", "127.0.0.1:16379"}, {"valkey", "BROADCAST_TEST_VALKEY_ADDR", "127.0.0.1:16380"}, {"nats", "BROADCAST_TEST_NATS_URL", "nats://127.0.0.1:14222"}} {
		t.Run(item.driver, func(t *testing.T) {
			if endpoint := os.Getenv(item.key); endpoint != "" {
				item.endpoint = endpoint
			}
			prefix := "BROADCAST_TEST_" + strings.ToUpper(item.driver)
			user, password := os.Getenv(prefix+"_USERNAME"), os.Getenv(prefix+"_PASSWORD")
			a := authApp(t)
			alice, err := a.Login(t.Context(), "alice@example.test", "correct-example-password", false, "127.0.0.1")
			if err != nil {
				t.Fatal(err)
			}
			bob, err := a.Login(t.Context(), "bob@example.test", "correct-example-password", false, "127.0.0.1")
			if err != nil {
				t.Fatal(err)
			}
			proxy := newFailureProxy(t, item.endpoint)
			endpoint := proxy.endpoint(item.driver)
			namespace := fmt.Sprintf("ws-%s-%d", item.driver, time.Now().UnixNano())
			first := startGateway(t, gateway, a, item.driver, endpoint, namespace, user, password)
			second := startGateway(t, plugin, a, item.driver, endpoint, namespace, user, password, "both")
			left := wsConnect(t, first.address, alice.Cookie, []string{"orders.42", "room.7"})
			right := wsConnect(t, second.address, alice.Cookie, []string{"orders.42", "room.7"})
			unrelated := wsConnect(t, second.address, bob.Cookie, []string{"room.8"})
			mixed := channelStream(t, second.address, alice.Cookie, "room.7")
			publishWorker(t, worker, a, item.driver, endpoint, namespace+"-other", user, password, "wrong-namespace")
			publishWorker(t, worker, a, item.driver, endpoint, namespace, user, password, "worker-event")
			eventFrame(t, left, "worker-event")
			eventFrame(t, right, "worker-event")
			workerChannel(t, worker, a, item.driver, endpoint, namespace, user, password, "bob-marker", "room.8")
			eventFrame(t, unrelated, "bob-marker")
			wsSend(t, left, `{"type":"request","id":"1","action":"chat.send","data":{"roomId":"7","text":"Across instances"}}`)
			var resultID string
			seen := map[string]bool{}
			for len(seen) < 2 {
				frame := left.next(t)
				kind := string(frame["type"])
				seen[kind] = true
				if kind == `"result"` {
					var result struct {
						MessageID string `json:"messageId"`
					}
					if json.Unmarshal(frame["data"], &result) != nil {
						t.Fatal("result")
					}
					resultID = result.MessageID
				} else if kind != `"broadcast"` {
					t.Fatal(frame)
				}
			}
			frame := right.next(t)
			var event broadcast.Event
			if string(frame["type"]) != `"broadcast"` || json.Unmarshal(frame["event"], &event) != nil || !strings.Contains(string(event.Data), resultID) {
				t.Fatal("remote action broadcast", frame)
			}
			sseEvent := mixed.next(t)
			if sseEvent.kind != "broadcast" || !strings.Contains(string(sseEvent.data), resultID) {
				t.Fatal("mixed transport event", sseEvent)
			}
			var count int
			if err = a.DB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM broadcast_example_messages").Scan(&count); err != nil || count != 1 {
				t.Fatal("action not committed once", count, err)
			}
			// Membership ACK precedes delivery through the new exact topic.
			wsSend(t, right, `{"type":"unsubscribe","id":"1","channels":["orders.42"]}`)
			if string(right.next(t)["type"]) != `"unsubscribed"` {
				t.Fatal("removal ack")
			}
			wsSend(t, right, `{"type":"subscribe","id":"2","channels":["orders.42"]}`)
			if string(right.next(t)["type"]) != `"subscribed"` {
				t.Fatal("addition ack")
			}
			// An uncertain backend gap fences old connections; no publications/actions
			// are replayed after an independently reauthorized connection is established.
			proxy.pause()
			for _, wire := range []*websocketWire{left, right} {
				if string(wire.next(t)["type"]) != `"stream.reset"` {
					t.Fatal("backend gap not signaled")
				}
			}
			assertWebSocketProbe(t, first.address, alice.Cookie, 503)
			proxy.paused.Store(false)
			restored := wsConnect(t, second.address, alice.Cookie, []string{"orders.42"})
			publishWorker(t, worker, a, item.driver, endpoint, namespace, user, password, "after-gap")
			eventFrame(t, restored, "after-gap")
			second.stop(t) // SIGTERM with a live restored WebSocket and both adapters.
			first.stop(t)
		})
	}
}

func assertWebSocketProbe(t *testing.T, address string, cookie *http.Cookie, status int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, "HEAD", "http://"+address+"/broadcast/ws?channel=orders.42", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.AddCookie(cookie)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != status {
		t.Fatal(response.StatusCode, status)
	}
}

// The proxy chooses an upstream for each new Upgrade, with no affinity. It
// explicitly owns hijacked frontend sockets rather than relying on HTTP.Close.
func roundRobinGateway(t *testing.T, addresses ...string) *httptest.Server {
	t.Helper()
	var next atomic.Uint32
	var mu sync.Mutex
	hijacked := map[net.Conn]bool{}
	proxy := &httputil.ReverseProxy{Rewrite: func(request *httputil.ProxyRequest) {
		r := request.Out
		r.Host = request.In.Host
		address := addresses[len(addresses)-1]
		if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			address = addresses[int(next.Add(1)-1)%len(addresses)]
		}
		r.URL.Scheme = "http"
		r.URL.Host = address
	}, ModifyResponse: func(r *http.Response) error { r.Header.Set("X-Upstream", r.Request.URL.Host); return nil }}
	server := httptest.NewUnstartedServer(proxy)
	server.Config.ConnState = func(c net.Conn, state http.ConnState) {
		if state == http.StateHijacked {
			mu.Lock()
			hijacked[c] = true
			mu.Unlock()
		}
	}
	server.Start()
	t.Cleanup(func() {
		mu.Lock()
		for conn := range hijacked {
			_ = conn.Close()
		}
		mu.Unlock()
		server.Close()
	})
	return server
}
