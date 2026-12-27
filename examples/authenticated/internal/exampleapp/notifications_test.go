package exampleapp

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/job/payload"
	auth "github.com/go-hypercube/hypercube-auth"
	"github.com/go-hypercube/hypercube-broadcast/examples/authenticated/internal/testdelivery"
	mail "github.com/go-hypercube/hypercube-mail"
	"github.com/go-hypercube/hypercube-mail/mailtest"
	notification "github.com/go-hypercube/hypercube-notification"
)

// TestOpenRequiresNotifications prevents email authentication from starting without delivery.
func TestOpenRequiresNotifications(t *testing.T) {
	a, err := Open(t.Context(), Options{DatabasePath: filepath.Join(t.TempDir(), "missing.sqlite"), Key: []byte(strings.Repeat("k", 32))})
	if err == nil {
		_ = a.Close()
		t.Fatal("email authentication started without notification infrastructure")
	}
}

// TestOpenNotificationReadiness rejects incomplete delivery even though registration is disabled.
func TestOpenNotificationReadiness(t *testing.T) {
	for _, scenario := range []string{"ready", "missing mail", "missing sender", "queue disabled", "missing encryption"} {
		t.Run(scenario, func(t *testing.T) {
			options, protector, _ := testdelivery.Options(t)
			switch scenario {
			case "missing mail":
				options.Channels = nil
			case "missing sender":
				channel, err := notification.NewMailChannel(notification.MailChannelOptions{Transport: mailtest.NewRecorder()})
				if err != nil {
					t.Fatal(err)
				}
				options.Channels = []notification.Channel{channel}
			case "queue disabled":
				options.Queue.Enabled = false
			case "missing encryption":
				var err error
				protector, err = payload.New(payload.Options{})
				if err != nil {
					t.Fatal(err)
				}
			}
			a, err := Open(t.Context(), Options{DatabasePath: filepath.Join(t.TempDir(), "readiness.sqlite"), Key: []byte(strings.Repeat("k", 32)), Notifications: options, JobPayloadEncryption: protector})
			if scenario == "ready" {
				if err != nil {
					t.Fatal(err)
				}
				if err = a.Close(); err != nil {
					t.Fatal(err)
				}
			} else if err == nil {
				_ = a.Close()
				t.Fatal("incomplete delivery accepted")
			}
		})
	}
}

// TestRecoverySurvivesRestart proves seeded auth queues encrypted mail and a fresh worker delivers it.
func TestRecoverySurvivesRestart(t *testing.T) {
	options, protector, recorder := testdelivery.Options(t)
	delivered := make(chan mail.Message, 1)
	channel, err := notification.NewMailChannel(notification.MailChannelOptions{From: mail.Address{Address: "sender@example.test"}, Transport: mail.TransportFunc(func(ctx context.Context, message mail.Message) error {
		if err := recorder.Send(ctx, message); err != nil {
			return err
		}
		delivered <- message
		return nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	options.Channels = []notification.Channel{channel}
	options.Queue.ChannelQueues = map[notification.ChannelID]string{notification.ChannelMail: "auth-mail"}
	a, err := Open(t.Context(), Options{DatabasePath: filepath.Join(t.TempDir(), "restart.sqlite"), Key: []byte(strings.Repeat("k", 32)), Notifications: options, JobPayloadEncryption: protector})
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Seed(t.Context(), "correct-example-password"); err != nil {
		t.Fatal(err)
	}
	// Mutating caller containers must not change registered routing or restart options.
	options.Channels[0] = nil
	options.Queue.ChannelQueues[notification.ChannelMail] = "wrong"
	token, err := a.Auth.BeginPasswordReset(t.Context(), auth.Email, "alice@example.test", "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	var encoded []byte
	var encoding int
	var queueName string
	if err = a.DB.QueryRowContext(t.Context(), "SELECT payload_encoding,payload,queue_name FROM hypercube_queue_messages").Scan(&encoding, &encoded, &queueName); err != nil {
		t.Fatal(err)
	}
	if encoding == 0 || bytes.Contains(encoded, []byte("alice@example.test")) || bytes.Contains(encoded, []byte("auth.password_reset")) || queueName != "auth-mail" {
		t.Fatal("recovery was not encrypted or correctly routed")
	}
	if len(recorder.Messages()) != 0 {
		t.Fatal("Open or submission started a consumer")
	}
	restart := a.Options()
	detached := a.Options()
	detached.Notifications.Channels[0] = nil
	detached.Notifications.Queue.ChannelQueues[notification.ChannelMail] = "wrong-again"
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	a, err = Open(t.Context(), restart)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	done := make(chan error, 1)
	go func() { done <- a.RunNotifications(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	var message mail.Message
	select {
	case message = <-delivered:
	case <-ctx.Done():
		t.Fatal("recovery worker did not deliver")
	}
	if len(message.To) != 1 || message.To[0].Address != "alice@example.test" || message.Subject != "Your authentication code" {
		t.Fatal("incorrect recovery addressing or content")
	}
	proof := regexp.MustCompile(`Your password reset code is: ([0-9]{6})\r\n`).FindStringSubmatch(message.Text)
	if len(proof) != 2 {
		t.Fatal("recovery code missing")
	}
	if err = a.Auth.ResetPassword(t.Context(), token, proof[1], "replacement-example-password"); err != nil {
		t.Fatal(err)
	}
	if _, err = a.Login(t.Context(), "alice@example.test", "replacement-example-password", true, "127.0.0.1"); err != nil {
		t.Fatal(err)
	}
}

// TestCloseJoinsNotificationBorrowers keeps SQL open until a canceled provider has returned.
func TestCloseJoinsNotificationBorrowers(t *testing.T) {
	options, protector, _ := testdelivery.Options(t)
	entered, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	channel, err := notification.NewMailChannel(notification.MailChannelOptions{From: mail.Address{Address: "sender@example.test"}, Transport: mail.TransportFunc(func(ctx context.Context, _ mail.Message) error {
		close(entered)
		<-ctx.Done()
		close(canceled)
		<-release
		return ctx.Err()
	})})
	if err != nil {
		t.Fatal(err)
	}
	options.Channels = []notification.Channel{channel}
	a, err := Open(t.Context(), Options{DatabasePath: filepath.Join(t.TempDir(), "join.sqlite"), Key: []byte(strings.Repeat("k", 32)), Notifications: options, JobPayloadEncryption: protector})
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Seed(t.Context(), "correct-example-password"); err != nil {
		t.Fatal(err)
	}
	if _, err = a.Auth.BeginPasswordReset(t.Context(), auth.Email, "alice@example.test", "127.0.0.1"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- a.RunNotifications(ctx) }()
	select {
	case <-entered:
	case <-ctx.Done():
		close(release)
		t.Fatal("provider did not enter")
	}
	if err = a.RunNotifications(ctx); !errors.Is(err, ErrNotificationsRunning) {
		t.Error("concurrent runner accepted", err)
	}
	closeDone := make(chan error, 1)
	go func() { closeDone <- a.Close() }()
	select {
	case <-canceled:
	case <-ctx.Done():
		close(release)
		t.Fatal("Close did not cancel provider")
	}
	select {
	case err := <-closeDone:
		t.Error("Close returned before borrower joined", err)
	default:
	}
	if err = a.DB.PingContext(ctx); err != nil {
		t.Error("SQL closed with active provider", err)
	}
	close(release)
	if err = <-closeDone; err != nil {
		t.Error(err)
	}
	if err = <-runDone; err != nil {
		t.Error(err)
	}
	if err = a.DB.PingContext(ctx); err == nil {
		t.Error("SQL remained open after joining")
	}
	if err = a.RunNotifications(ctx); !errors.Is(err, ErrApplicationClosing) {
		t.Error("runner restarted closed app", err)
	}
}
