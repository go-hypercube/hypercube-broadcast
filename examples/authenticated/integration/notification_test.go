package integration

import (
	"bytes"
	"context"
	"os"
	"testing"
	"time"

	auth "github.com/go-hypercube/hypercube-auth"
)

// TestServerDeliversQueuedRecovery proves command configuration starts real mail workers.
func TestServerDeliversQueuedRecovery(t *testing.T) {
	endpoint := os.Getenv("BROADCAST_TEST_REDIS_ADDR")
	if endpoint == "" {
		endpoint = "127.0.0.1:16379"
	}
	for _, command := range []string{"sse", "websocket", "plugin"} {
		t.Run(command, func(t *testing.T) {
			a := authApp(t)
			if _, err := a.Auth.BeginPasswordReset(t.Context(), auth.Email, "alice@example.test", "127.0.0.1"); err != nil {
				t.Fatal(err)
			}
			var data []byte
			var encoding int
			if err := a.DB.QueryRowContext(t.Context(), "SELECT payload_encoding,payload FROM hypercube_queue_messages").Scan(&encoding, &data); err != nil {
				t.Fatal(err)
			}
			if encoding == 0 || bytes.Contains(data, []byte("alice@example.test")) {
				t.Fatal("command recovery payload was not encrypted")
			}
			process := startGateway(t, buildBinary(t, command), a, "redis", endpoint, "recovery-"+command, "", "")
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			select {
			case message := <-process.mail:
				if !bytes.Contains([]byte(message), []byte("To: <alice@example.test>")) || !bytes.Contains([]byte(message), []byte("Your password reset code is:")) {
					t.Fatal("SMTP did not receive recovery mail")
				}
			case <-ctx.Done():
				t.Fatal("server notification worker did not deliver queued recovery")
			}
		})
	}
}
