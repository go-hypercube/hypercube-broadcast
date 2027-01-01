// Package exampleapp demonstrates authoritative SQL-backed authentication and
// application permissions. It is isolated from the broadcast production module.
package exampleapp

import (
	"errors"
	"maps"
	"net/http"
	"time"

	"github.com/go-hypercube/go-hypercube/appkey"

	"github.com/go-hypercube/go-hypercube/job/payload"
	notification "github.com/go-hypercube/hypercube-notification"
)

// Options selects shared application state. All gateway processes must use the
// same database, namespace and key; stores are never replaced by per-process maps.
type Options struct {
	// DatabasePath selects the shared SQLite file.
	DatabasePath string
	// Keys contains the application master keyring.
	Keys *appkey.Ring
	// Key supplies a standalone master for direct example tests.
	Key []byte
	// CookieName and Namespace select shared session and storage scopes.
	CookieName, Namespace string
	// Timeout bounds application operations.
	Timeout time.Duration
	// Notifications supplies mail channels and explicitly enabled queue configuration.
	Notifications notification.Options
	// JobPayloadEncryption protects notification jobs independently of auth keys.
	JobPayloadEncryption *payload.Protector
}

// normalize validates application settings and detaches mutable option containers.
func normalize(o Options) (Options, error) {
	if o.CookieName == "" {
		o.CookieName = "broadcast_session"
	}
	if o.Namespace == "" {
		o.Namespace = "broadcast-example"
	}
	if o.Timeout == 0 {
		o.Timeout = 5 * time.Second
	}
	if o.Keys == nil {
		var err error
		o.Keys, err = appkey.New(o.Key)
		if err != nil {
			return o, err
		}
	}
	if o.DatabasePath == "" || o.Timeout < 0 || (&http.Cookie{Name: o.CookieName, Value: "valid"}).Valid() != nil {
		return o, errors.New("example: invalid application options")
	}
	return cloneOptions(o), nil
}

// cloneOptions detaches mutable containers while borrowing immutable collaborators.
func cloneOptions(o Options) Options {
	o.Key = append([]byte(nil), o.Key...)
	o.Notifications.Channels = append([]notification.Channel(nil), o.Notifications.Channels...)
	o.Notifications.Queue.ChannelQueues = maps.Clone(o.Notifications.Queue.ChannelQueues)
	return o
}
