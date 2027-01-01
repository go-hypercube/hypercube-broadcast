// Package testdelivery supplies explicit mail fixtures to the authenticated example tests.
package testdelivery

import (
	"bytes"
	"testing"

	"github.com/go-hypercube/go-hypercube/appkey"
	"github.com/go-hypercube/go-hypercube/job/payload"
	mail "github.com/go-hypercube/hypercube-mail"
	"github.com/go-hypercube/hypercube-mail/mailtest"
	notification "github.com/go-hypercube/hypercube-notification"
)

// Options returns a queued recording mail channel and an independent test job keyring.
func Options(t *testing.T) (notification.Options, *payload.Protector, *mailtest.Recorder) {
	t.Helper()
	recorder := mailtest.NewRecorder()
	channel, err := notification.NewMailChannel(notification.MailChannelOptions{Transport: recorder, From: mail.Address{Address: "sender@example.test"}})
	if err != nil {
		t.Fatal(err)
	}
	masters, err := appkey.New(bytes.Repeat([]byte("k"), 32))
	if err != nil {
		t.Fatal(err)
	}
	keys, err := masters.Derive("job-payload")
	if err != nil {
		t.Fatal(err)
	}
	protector, err := payload.FromKeys(keys, false)
	if err != nil {
		t.Fatal(err)
	}
	return notification.Options{Channels: []notification.Channel{channel}, Queue: notification.QueueOptions{Enabled: true}}, protector, recorder
}
