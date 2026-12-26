package sse

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
)

func TestSSEHTTP1AndHTTP2(t *testing.T) {
	for _, h2 := range []bool{false, true} {
		name := "http1"
		if h2 {
			name = "http2"
		}
		t.Run(name, func(t *testing.T) {
			f := testkit.NewFanout()
			g := running(t, f, policies())
			s := httptest.NewUnstartedServer(g)
			s.EnableHTTP2 = h2
			s.Config.WriteTimeout = time.Second
			s.StartTLS()
			defer s.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			r, err := http.NewRequestWithContext(ctx, "GET", s.URL+"/events?channel=orders.42", nil)
			if err != nil {
				t.Fatal(err)
			}
			res, err := s.Client().Do(r)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = res.Body.Close() }()
			if res.StatusCode != 200 || res.Header.Get("Content-Type") != "text/event-stream; charset=utf-8" || res.Header.Get("Cache-Control") != "no-store" || res.Header.Get("X-Accel-Buffering") != "no" || res.Header.Get("Connection") != "" || res.Header.Get("Content-Length") != "" {
				t.Fatalf("%d %v", res.StatusCode, res.Header)
			}
			if h2 && res.ProtoMajor != 2 {
				t.Fatal(res.Proto)
			}
			reader := bufio.NewReader(res.Body)
			for _, want := range []string{"retry: 3000\n", "\n", "event: stream.ready\n", "data: {\"replay\":false}\n", "\n"} {
				line, err := reader.ReadString('\n')
				if err != nil || line != want {
					t.Fatalf("%q %v", line, err)
				}
			}
			if err = f.Publish(ctx, event()); err != nil {
				t.Fatal(err)
			}
			line, err := reader.ReadString('\n')
			if err != nil || line != "event: broadcast\n" {
				t.Fatalf("%q %v", line, err)
			}
			cancel()
		})
	}
}

func TestSSERejectsUnfinishedRequestBody(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPost} {
		for _, framing := range []string{"Content-Length: 1\r\n", "Transfer-Encoding: chunked\r\n"} {
			t.Run(method+framing[:3], func(t *testing.T) {
				f := testkit.NewFanout()
				g := running(t, f, policies())
				server := httptest.NewServer(g)
				defer server.Close()
				connection, err := net.DialTimeout("tcp", strings.TrimPrefix(server.URL, "http://"), time.Second)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = connection.Close() }()
				if err = connection.SetDeadline(time.Now().Add(time.Second)); err != nil {
					t.Fatal(err)
				}
				if _, err = fmt.Fprintf(connection, "%s /events?channel=orders.42 HTTP/1.1\r\nHost: example.test\r\n%s\r\n", method, framing); err != nil {
					t.Fatal(err)
				}
				response, err := http.ReadResponse(bufio.NewReader(connection), &http.Request{Method: method})
				if err != nil {
					t.Fatal("unfinished request body blocked finite response:", err)
				}
				defer func() { _ = response.Body.Close() }()
				want := http.StatusBadRequest
				if method == http.MethodPost {
					want = http.StatusMethodNotAllowed
				}
				if response.StatusCode != want || !response.Close {
					t.Fatalf("status=%d close=%v", response.StatusCode, response.Close)
				}
				if len(f.History()) != 0 {
					t.Fatal("request body reached subscription admission")
				}
				join, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				if err = server.Config.Shutdown(join); err != nil {
					t.Fatalf("unread body blocked shutdown while peer stayed open: %v", err)
				}
			})
		}
	}
}
