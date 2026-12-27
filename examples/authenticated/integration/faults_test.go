package integration

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/examples/authenticated/internal/exampleapp"
	nats "github.com/nats-io/nats.go"
	redis "github.com/redis/go-redis/v9"
	valkey "github.com/valkey-io/valkey-go"
)

// assertProbe checks finite admission without allocating a stream subscription.
func assertProbe(t *testing.T, address string, cookie *http.Cookie, want int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "HEAD", "http://"+address+"/broadcast/events?channel=orders.42", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.AddCookie(cookie)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != want {
		t.Fatalf("probe=%d want=%d", res.StatusCode, want)
	}
	if want == 503 && res.Header.Get("Retry-After") == "" {
		t.Fatal("missing retry hint")
	}
}

// rawPublication deliberately bypasses validating Service to test ingress boundaries
// against the actual broker, without changing any production driver.
func rawPublication(t *testing.T, driver, address, namespace, physical, logical, user, password string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	topic, err := broadcast.ChannelTopic(namespace, physical)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := broadcast.EncodeEvent(broadcast.Event{ID: "malformed-route", Channel: logical, Name: "state.changed", Time: time.Now().UTC(), Data: json.RawMessage(`{"changed":true}`)}, 65536)
	if err != nil {
		t.Fatal(err)
	}
	switch driver {
	case "redis":
		c := redis.NewClient(&redis.Options{Addr: address, Username: user, Password: password, MaxRetries: -1})
		defer func() { _ = c.Close() }()
		err = c.Publish(ctx, topic, raw).Err()
	case "valkey":
		var c valkey.Client
		c, err = valkey.NewClient(valkey.ClientOption{InitAddress: []string{address}, Username: user, Password: password, DisableRetry: true})
		if err == nil {
			defer c.Close()
			err = c.Do(ctx, c.B().Publish().Channel(topic).Message(string(raw)).Build()).Error()
		}
	case "nats":
		var c *nats.Conn
		c, err = nats.Connect(address, nats.UserInfo(user, password), nats.NoReconnect(), nats.Timeout(5*time.Second))
		if err == nil {
			defer c.Close()
			err = c.Publish(topic, raw)
			if err == nil {
				err = c.FlushWithContext(ctx)
			}
		}
	}
	if err != nil {
		t.Fatalf("raw ingress fixture: %v", err)
	}
}

// ackLoss forwards one complete publication to the real broker, then consumes its
// response without delivering it. Both directions have a bounded buffer and join.
type ackLoss struct{ publications atomic.Int32 }

func (a *ackLoss) transport(driver string) func(net.Conn, net.Conn) {
	return func(client, upstream net.Conn) {
		var submitted atomic.Bool
		var joined sync.WaitGroup
		joined.Add(2)
		closeBoth := func() { _ = client.Close(); _ = upstream.Close() }
		go func() {
			defer joined.Done()
			defer closeBoth()
			reader := bufio.NewReaderSize(client, 4096)
			for {
				raw, isPublish, err := publicationCommand(reader, driver)
				if err != nil {
					return
				}
				if isPublish {
					a.publications.Add(1)
					submitted.Store(true)
				}
				if _, err = upstream.Write(raw); err != nil {
					return
				}
			}
		}()
		go func() {
			defer joined.Done()
			defer closeBoth()
			buffer := make([]byte, 4096)
			for {
				n, err := upstream.Read(buffer)
				if n > 0 {
					if submitted.Load() {
						return
					}
					if _, writeErr := client.Write(buffer[:n]); writeErr != nil {
						return
					}
				}
				if err != nil {
					return
				}
			}
		}()
		joined.Wait()
	}
}

// publicationCommand reads only bounded client protocol frames; it retains no
// credentials or payload after forwarding. RESP arrays and NATS PUB are sufficient
// for the pinned native SDKs used by this dedicated publish-once connection.
func publicationCommand(reader *bufio.Reader, driver string) ([]byte, bool, error) {
	line, err := reader.ReadSlice('\n')
	if err != nil {
		return nil, false, err
	}
	raw := bytes.Clone(line)
	if driver == "nats" {
		fields := strings.Fields(string(line))
		if len(fields) == 0 {
			return nil, false, io.ErrUnexpectedEOF
		}
		if fields[0] != "PUB" {
			return raw, false, nil
		}
		n, err := strconv.Atoi(fields[len(fields)-1])
		if err != nil || n < 0 || n > 66048 {
			return nil, false, io.ErrUnexpectedEOF
		}
		payload := make([]byte, n+2)
		_, err = io.ReadFull(reader, payload)
		return append(raw, payload...), true, err
	}
	if len(line) < 4 || line[0] != '*' {
		return nil, false, io.ErrUnexpectedEOF
	}
	count, err := strconv.Atoi(strings.TrimSpace(string(line[1:])))
	if err != nil || count < 1 || count > 64 {
		return nil, false, io.ErrUnexpectedEOF
	}
	publish := false
	for i := 0; i < count; i++ {
		header, err := reader.ReadSlice('\n')
		if err != nil {
			return nil, false, err
		}
		raw = append(raw, header...)
		if len(header) < 4 || header[0] != '$' {
			return nil, false, io.ErrUnexpectedEOF
		}
		n, err := strconv.Atoi(strings.TrimSpace(string(header[1:])))
		if err != nil || n < 0 || n > 66048 || len(raw)+n > 131072 {
			return nil, false, io.ErrUnexpectedEOF
		}
		value := make([]byte, n+2)
		if _, err = io.ReadFull(reader, value); err != nil {
			return nil, false, err
		}
		raw = append(raw, value...)
		if i == 0 {
			publish = strings.EqualFold(string(value[:n]), "PUBLISH")
		}
	}
	return raw, publish, nil
}

func publishUncertain(t *testing.T, binary string, a *exampleapp.Application, driver, endpoint, namespace, user, password string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "--driver", driver, "--endpoint", endpoint, "--namespace", namespace, "--id", "uncertain-once", "--channel", "orders.42")
	cmd.Env = childEnv(t, a.Options().Key, user, password)
	out, diagnostic := &childOutput{}, &childOutput{}
	cmd.Stdout = out
	cmd.Stderr = diagnostic
	if err := cmd.Run(); err == nil {
		t.Fatal("worker reported success despite lost reply")
	}
	var result struct {
		Error string `json:"error"`
	}
	if json.Unmarshal([]byte(out.String()), &result) != nil || result.Error != "submission_uncertain" {
		t.Fatalf("unexpected worker classification: %s %s", out.String(), diagnostic.String())
	}
}
