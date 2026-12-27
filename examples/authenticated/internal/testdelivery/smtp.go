package testdelivery

import (
	"bufio"
	"crypto/tls"
	"encoding/base64"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// SMTP starts a joined implicit-TLS SMTP fixture with a test CA and records DATA.
// Every connection has a finite deadline; cleanup closes and joins all connections.
func SMTP(t *testing.T) (address, caFile string, messages <-chan string) {
	t.Helper()
	certificateServer := httptest.NewTLSServer(http.NotFoundHandler())
	certificate := certificateServer.TLS.Certificates[0]
	certificateServer.Close()
	caFile = filepath.Join(t.TempDir(), "smtp-ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Certificate[0]}), 0o600); err != nil {
		t.Fatal(err)
	}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS12})
	if err != nil {
		t.Fatal(err)
	}
	data := make(chan string, 32)
	done := make(chan struct{})
	var workers sync.WaitGroup
	var mu sync.Mutex
	connections := map[net.Conn]bool{}
	go func() {
		defer close(done)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			connections[conn] = true
			mu.Unlock()
			workers.Go(func() {
				defer func() { _ = conn.Close(); mu.Lock(); delete(connections, conn); mu.Unlock() }()
				serveSMTP(conn, data)
			})
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
		mu.Lock()
		for conn := range connections {
			_ = conn.Close()
		}
		mu.Unlock()
		workers.Wait()
	})
	return listener.Addr().String(), caFile, data
}

// serveSMTP acknowledges one mail transaction and records only test-owned DATA.
func serveSMTP(conn net.Conn, messages chan<- string) {
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	reader := bufio.NewReader(conn)
	if _, err := io.WriteString(conn, "220 localhost ESMTP\r\n"); err != nil {
		return
	}
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return
		}
		var response string
		switch {
		case strings.HasPrefix(line, "EHLO"), strings.HasPrefix(line, "HELO"):
			response = "250 localhost\r\n"
		case strings.HasPrefix(line, "MAIL FROM:"), strings.HasPrefix(line, "RCPT TO:"):
			response = "250 OK\r\n"
		case strings.TrimSpace(line) == "DATA":
			if _, err = io.WriteString(conn, "354 send message\r\n"); err != nil {
				return
			}
			var body strings.Builder
			for {
				line, err = reader.ReadString('\n')
				if err != nil {
					return
				}
				if line == ".\r\n" {
					break
				}
				if body.Len()+len(line) > 1<<20 {
					return
				}
				body.WriteString(line)
			}
			select {
			case messages <- body.String():
			default:
				return
			}
			response = "250 accepted\r\n"
		case strings.TrimSpace(line) == "QUIT":
			_, _ = io.WriteString(conn, "221 bye\r\n")
			return
		default:
			response = "500 unsupported\r\n"
		}
		if _, err = io.WriteString(conn, response); err != nil {
			return
		}
	}
}

// Environment configures real SMTP in child commands with independent test job keys.
func Environment(t *testing.T) ([]string, <-chan string) {
	t.Helper()
	address, ca, messages := SMTP(t)
	return []string{
		"MAIL_FROM=sender@example.test", "MAIL_SMTP_ADDRESS=" + address,
		"MAIL_SMTP_IMPLICIT_TLS=true", "SSL_CERT_FILE=" + ca,
		"NOTIFICATION_QUEUE_ENABLED=true", "JOB_PAYLOAD_ACTIVE_KEY_ID=test-jobs",
		`JOB_PAYLOAD_KEYS={"test-jobs":"` + base64.StdEncoding.EncodeToString([]byte(strings.Repeat("\x09", 32))) + `"}`,
	}, messages
}
