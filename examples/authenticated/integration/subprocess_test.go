package integration

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/go-hypercube/hypercube-broadcast/examples/authenticated/internal/testdelivery"

	"github.com/go-hypercube/hypercube-broadcast/examples/authenticated/internal/exampleapp"
)

// Bounded child diagnostics never accumulate an unbounded process log.
type childOutput struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (w *childOutput) Write(data []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := len(data)
	remaining := 65536 - w.buffer.Len()
	if remaining > 0 {
		_, _ = w.buffer.Write(data[:min(len(data), remaining)])
	}
	return n, nil
}
func (w *childOutput) String() string { w.mu.Lock(); defer w.mu.Unlock(); return w.buffer.String() }

type gatewayProcess struct {
	command *exec.Cmd
	done    chan struct{}
	err     error
	output  *childOutput
	pipe    io.ReadCloser
	address string
	// mail receives SMTP DATA accepted by this process fixture.
	mail <-chan string
}

func (p *gatewayProcess) stop(t *testing.T) {
	t.Helper()
	select {
	case <-p.done:
	default:
		_ = p.command.Process.Signal(syscall.SIGTERM)
	}
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	select {
	case <-p.done:
	case <-timer.C:
		_ = p.command.Process.Kill()
		<-p.done
		t.Error("gateway did not honor SIGTERM")
	}
	_ = p.pipe.Close()
	if p.err != nil {
		t.Errorf("gateway exit: %v; %s", p.err, p.output.String())
	}
}

func buildBinary(t *testing.T, name string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "build", "-buildvcs=false", "-race", "-o", path, "./cmd/"+name)
	cmd.Dir = ".."
	cmd.Env = append(os.Environ(), "GOTOOLCHAIN=local")
	out := &childOutput{}
	cmd.Stdout = out
	cmd.Stderr = out
	if err := cmd.Run(); err != nil {
		t.Fatalf("build %s: %v %s", name, err, out.String())
	}
	return path
}

func childEnv(t *testing.T, key []byte, user, password string) []string {
	t.Helper()
	var env []string
	for _, item := range os.Environ() {
		if !strings.HasPrefix(item, "APP_KEY=") && !strings.HasPrefix(item, "APP_PREVIOUS_KEYS=") && !strings.HasPrefix(item, "BROADCAST_") && !strings.HasPrefix(item, "MAIL_") && !strings.HasPrefix(item, "NOTIFICATION_") && !strings.HasPrefix(item, "JOB_PAYLOAD_") && !strings.HasPrefix(item, "SSL_CERT_FILE=") {
			env = append(env, item)
		}
	}
	return append(env, "APP_KEY="+base64.StdEncoding.EncodeToString(key), "BROADCAST_USERNAME="+user, "BROADCAST_PASSWORD="+password)
}

func startGateway(t *testing.T, binary string, a *exampleapp.Application, driver, endpoint, namespace, user, password string, transport ...string) *gatewayProcess {
	t.Helper()
	p := &gatewayProcess{done: make(chan struct{}), output: &childOutput{}}
	listen := "127.0.0.1:0"
	pluginExecutable := filepath.Base(binary) == "plugin"
	if pluginExecutable {
		listen = availableAddress(t)
	}
	p.command = exec.Command(binary, "--driver", driver, "--endpoint", endpoint, "--namespace", namespace, "--app-namespace", a.Options().Namespace, "--db", a.Options().DatabasePath, "--listen", listen, "--heartbeat", "100ms", "--recheck", "50ms")
	if len(transport) > 0 {
		p.command.Args = append(p.command.Args, "--transport", transport[0])
	}
	deliveryEnv, messages := testdelivery.Environment(t)
	p.mail = messages
	p.command.Env = append(childEnv(t, a.Options().Key, user, password), deliveryEnv...)
	p.command.Stderr = p.output
	var err error
	p.pipe, err = p.command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = p.command.Start(); err != nil {
		_ = p.pipe.Close()
		t.Fatal(err)
	}
	go func() { p.err = p.command.Wait(); close(p.done) }()
	t.Cleanup(func() { p.stop(t) })
	if pluginExecutable {
		p.address = listen
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		for {
			connection, err := (&net.Dialer{}).DialContext(ctx, "tcp", listen)
			if err == nil {
				_ = connection.Close()
				return p
			}
			select {
			case <-p.done:
				t.Fatal("plugin exited before listening", p.output.String())
			case <-ctx.Done():
				t.Fatal("plugin did not listen", ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	ready := make(chan string, 1)
	scanned := make(chan struct{})
	go func() {
		defer close(scanned)
		scanner := bufio.NewScanner(p.pipe)
		scanner.Buffer(make([]byte, 1024), 8192)
		if scanner.Scan() {
			var output struct {
				Listening string `json:"listening"`
			}
			if json.Unmarshal(scanner.Bytes(), &output) == nil {
				ready <- output.Listening
			}
		}
	}()
	select {
	case p.address = <-ready:
	case <-p.done:
		<-scanned
		t.Fatalf("gateway exited before readiness: %s", p.output.String())
	case <-time.After(10 * time.Second):
		_ = p.command.Process.Kill()
		_ = p.pipe.Close()
		<-scanned
		t.Fatal("gateway readiness timed out")
	}
	if p.address == "" {
		t.Fatal("missing listener address")
	}
	<-scanned
	return p
}

func publishWorker(t *testing.T, binary string, a *exampleapp.Application, driver, endpoint, namespace, user, password, id string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "--driver", driver, "--endpoint", endpoint, "--namespace", namespace, "--id", id, "--channel", "orders.42", "--data", `{"changed":true}`)
	cmd.Env = childEnv(t, a.Options().Key, user, password)
	out := &childOutput{}
	cmd.Stdout = out
	cmd.Stderr = out
	if err := cmd.Run(); err != nil {
		t.Fatalf("publish-once worker: %v %s", err, out.String())
	}
	var ack struct {
		Published string `json:"published"`
	}
	if json.Unmarshal([]byte(out.String()), &ack) != nil || ack.Published != id {
		t.Fatal("worker did not report backend acceptance")
	}
}

type (
	wireStream struct {
		body    io.ReadCloser
		scanner *bufio.Scanner
	}
	wireFrame struct {
		kind, id string
		data     json.RawMessage
	}
)

func (s *wireStream) next(t *testing.T) wireFrame {
	t.Helper()
	var frame wireFrame
	var data []string
	size := 0
	for s.scanner.Scan() {
		line := s.scanner.Text()
		size += len(line) + 1
		if size > 65536+512 {
			t.Fatal("oversized wire frame")
		}
		if line == "" {
			if frame.kind != "" && len(data) > 0 {
				frame.data = []byte(strings.Join(data, "\n"))
				return frame
			}
			frame = wireFrame{}
			data = nil
			size = 0
			continue
		}
		switch {
		case strings.HasPrefix(line, "event: "):
			frame.kind = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "id: "):
			frame.id = strings.TrimPrefix(line, "id: ")
		case strings.HasPrefix(line, "data: "):
			data = append(data, strings.TrimPrefix(line, "data: "))
		}
	}
	t.Fatalf("stream ended before frame: %v", s.scanner.Err())
	return frame
}

func streamRequest(t *testing.T, address string, cookie *http.Cookie) *wireStream {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	client := &http.Client{Timeout: 30 * time.Second}
	target := "http://" + address + "/broadcast/events?channel=orders.42"
	for {
		request, err := http.NewRequestWithContext(ctx, "HEAD", target, nil)
		if err != nil {
			t.Fatal(err)
		}
		request.AddCookie(cookie)
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		if response.StatusCode == 204 {
			break
		}
		if response.StatusCode != 503 {
			t.Fatalf("probe status %d", response.StatusCode)
		}
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			t.Fatal(ctx.Err())
		}
	}
	request, err := http.NewRequestWithContext(ctx, "GET", target, nil)
	if err != nil {
		t.Fatal(err)
	}
	request.AddCookie(cookie)
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != 200 {
		_ = response.Body.Close()
		t.Fatalf("GET status %d", response.StatusCode)
	}
	t.Cleanup(func() { _ = response.Body.Close() })
	scanner := bufio.NewScanner(response.Body)
	scanner.Buffer(make([]byte, 1024), 65536+512)
	s := &wireStream{response.Body, scanner}
	if frame := s.next(t); frame.kind != "stream.ready" {
		t.Fatal(frame.kind)
	}
	return s
}

// failureProxy owns its listener, bounded connection slots, both copy directions
// and all native connections. Pause cuts established sessions and refuses new ones.
type failureProxy struct {
	transport   func(net.Conn, net.Conn)
	listener    net.Listener
	target      string
	paused      atomic.Bool
	mu          sync.Mutex
	connections map[net.Conn]bool
	accepted    chan struct{}
	workers     sync.WaitGroup
	slots       chan struct{}
	life        context.Context
	cancel      context.CancelFunc
}

func newFailureProxy(t *testing.T, endpoint string) *failureProxy {
	t.Helper()
	return newTransportProxy(t, endpoint, nil)
}

func newTransportProxy(t *testing.T, endpoint string, transport func(net.Conn, net.Conn)) *failureProxy {
	t.Helper()
	target := endpoint
	if strings.Contains(endpoint, "://") {
		u, err := url.Parse(endpoint)
		if err != nil {
			t.Fatal(err)
		}
		target = u.Host
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	life, cancel := context.WithCancel(t.Context())
	p := &failureProxy{transport: transport, listener: listener, target: target, connections: make(map[net.Conn]bool), accepted: make(chan struct{}), slots: make(chan struct{}, 16), life: life, cancel: cancel}
	go func() {
		defer close(p.accepted)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			select {
			case p.slots <- struct{}{}:
				p.workers.Add(1)
				go p.forward(conn)
			default:
				_ = conn.Close()
			}
		}
	}()
	t.Cleanup(func() { p.cancel(); _ = p.listener.Close(); p.pause(); <-p.accepted; p.workers.Wait() })
	return p
}

func (p *failureProxy) forward(client net.Conn) {
	defer p.workers.Done()
	defer func() { <-p.slots }()
	defer func() { _ = client.Close() }()
	if p.paused.Load() {
		return
	}
	ctx, cancel := context.WithTimeout(p.life, 5*time.Second)
	upstream, err := (&net.Dialer{}).DialContext(ctx, "tcp", p.target)
	cancel()
	if err != nil {
		return
	}
	defer func() { _ = upstream.Close() }()
	p.mu.Lock()
	if p.paused.Load() || p.life.Err() != nil {
		p.mu.Unlock()
		return
	}
	p.connections[client] = true
	p.connections[upstream] = true
	p.mu.Unlock()
	defer func() { p.mu.Lock(); delete(p.connections, client); delete(p.connections, upstream); p.mu.Unlock() }()
	if p.transport != nil {
		p.transport(client, upstream)
		return
	}
	var joined sync.WaitGroup
	joined.Add(2)
	copyOne := func(to, from net.Conn) {
		defer joined.Done()
		_, _ = io.Copy(to, from)
		_ = client.Close()
		_ = upstream.Close()
	}
	go copyOne(client, upstream)
	go copyOne(upstream, client)
	joined.Wait()
}

func (p *failureProxy) pause() {
	p.paused.Store(true)
	p.mu.Lock()
	defer p.mu.Unlock()
	for conn := range p.connections {
		_ = conn.Close()
	}
}

func (p *failureProxy) endpoint(driver string) string {
	endpoint := p.listener.Addr().String()
	if driver == "nats" {
		return "nats://" + endpoint
	}
	return endpoint
}

func TestSSECrossProcessRealBackends(t *testing.T) {
	cases := []struct{ driver, key, address string }{{"redis", "BROADCAST_TEST_REDIS_ADDR", "127.0.0.1:16379"}, {"valkey", "BROADCAST_TEST_VALKEY_ADDR", "127.0.0.1:16380"}, {"nats", "BROADCAST_TEST_NATS_URL", "nats://127.0.0.1:14222"}}
	for i := range cases {
		if configured := os.Getenv(cases[i].key); configured != "" {
			cases[i].address = configured
		}
	}
	gateway, worker := buildBinary(t, "sse"), buildBinary(t, "worker")
	for _, item := range cases {
		t.Run(item.driver, func(t *testing.T) {
			a := authApp(t)
			login, err := a.Login(t.Context(), "alice@example.test", "correct-example-password", false, "127.0.0.1")
			if err != nil {
				t.Fatal(err)
			}
			prefix := "BROADCAST_TEST_" + strings.ToUpper(item.driver)
			user, password := os.Getenv(prefix+"_USERNAME"), os.Getenv(prefix+"_PASSWORD")
			proxy := newFailureProxy(t, item.address)
			endpoint := proxy.endpoint(item.driver)
			namespace := fmt.Sprintf("sse-%s-%d", item.driver, time.Now().UnixNano())
			proxy.pause()
			first := startGateway(t, gateway, a, item.driver, endpoint, namespace, user, password)
			second := startGateway(t, gateway, a, item.driver, endpoint, namespace, user, password)
			assertProbe(t, first.address, login.Cookie, 503)
			assertProbe(t, first.address, &http.Cookie{Name: login.Cookie.Name, Value: "invalid"}, 401)
			proxy.paused.Store(false)
			left, right := streamRequest(t, first.address, login.Cookie), streamRequest(t, second.address, login.Cookie)
			publishWorker(t, worker, a, item.driver, endpoint, namespace+"-other", user, password, "wrong-namespace")
			publishWorker(t, worker, a, item.driver, endpoint, namespace, user, password, "cross-process")
			for _, s := range []*wireStream{left, right} {
				frame := s.next(t)
				for frame.kind != "broadcast" {
					frame = s.next(t)
				}
				var event struct {
					ID, Channel string
					Data        json.RawMessage
				}
				if json.Unmarshal(frame.data, &event) != nil || frame.id != "cross-process" || event.ID != frame.id || event.Channel != "orders.42" || string(event.Data) != `{"changed":true}` {
					t.Fatalf("invalid distributed envelope id=%q", frame.id)
				}
			}
			bob, err := a.Login(t.Context(), "bob@example.test", "correct-example-password", false, "127.0.0.1")
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			request, err := http.NewRequestWithContext(ctx, "HEAD", "http://"+first.address+"/broadcast/events?channel=orders.42&subject="+exampleapp.AliceID, nil)
			if err != nil {
				t.Fatal(err)
			}
			request.AddCookie(bob.Cookie)
			response, err := http.DefaultClient.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			_ = response.Body.Close()
			if response.StatusCode != 403 {
				t.Fatal("forged subject bypassed SQL ACL")
			}
			rawPublication(t, item.driver, item.address, namespace, "account.bob", "orders.42", user, password)
			publishWorker(t, worker, a, item.driver, endpoint, namespace, user, password, "physical-topic-marker")
			for _, s := range []*wireStream{left, right} {
				if frame := s.next(t); frame.kind != "broadcast" || frame.id != "physical-topic-marker" {
					t.Fatal("wrong physical topic crossed channel boundary")
				}
			}
			rawPublication(t, item.driver, item.address, namespace, "orders.42", "account.bob", user, password)
			for _, s := range []*wireStream{left, right} {
				if frame := s.next(t); frame.kind != "stream.reset" || !bytes.Contains(frame.data, []byte("invalid_backend_event")) {
					t.Fatal("mismatched payload did not invalidate stream")
				}
			}
			left, right = streamRequest(t, first.address, login.Cookie), streamRequest(t, second.address, login.Cookie)
			proxy.pause()
			// A live peer should see the attempted reset. Readiness must remain closed
			// until a new acknowledged session has been established after restoration.
			for _, s := range []*wireStream{left, right} {
				frame := s.next(t)
				if frame.kind != "stream.reset" {
					t.Fatalf("expected backend gap reset, got %s", frame.kind)
				}
			}
			request, err = http.NewRequestWithContext(ctx, "HEAD", "http://"+first.address+"/broadcast/events?channel=orders.42", nil)
			if err != nil {
				t.Fatal(err)
			}
			request.AddCookie(login.Cookie)
			response, err = http.DefaultClient.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			_ = response.Body.Close()
			if response.StatusCode != 503 {
				t.Fatalf("recovery admission=%d", response.StatusCode)
			}
			proxy.paused.Store(false)
			freshLeft, freshRight := streamRequest(t, first.address, login.Cookie), streamRequest(t, second.address, login.Cookie)
			publishWorker(t, worker, a, item.driver, endpoint, namespace, user, password, "after-recovery")
			for _, s := range []*wireStream{freshLeft, freshRight} {
				frame := s.next(t)
				for frame.kind != "broadcast" {
					frame = s.next(t)
				}
				if frame.id != "after-recovery" {
					t.Fatal("queued pre-gap event survived recovery")
				}
			}
			loss := &ackLoss{}
			lostProxy := newTransportProxy(t, item.address, loss.transport(item.driver))
			publishUncertain(t, worker, a, item.driver, lostProxy.endpoint(item.driver), namespace, user, password)
			for _, s := range []*wireStream{freshLeft, freshRight} {
				if frame := s.next(t); frame.kind != "broadcast" || frame.id != "uncertain-once" {
					t.Fatal("lost reply publication did not reach both gateways")
				}
			}
			if loss.publications.Load() != 1 {
				t.Fatal("publication was retried after lost acknowledgement")
			}
			publishWorker(t, worker, a, item.driver, endpoint, namespace, user, password, "no-replay-marker")
			for _, s := range []*wireStream{freshLeft, freshRight} {
				if frame := s.next(t); frame.kind != "broadcast" || frame.id != "no-replay-marker" {
					t.Fatal("uncertain publication replayed")
				}
			}
			first.stop(t)
			second.stop(t)
		})
	}
}
