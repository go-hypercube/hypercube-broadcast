// Package exampleapp demonstrates authoritative SQL-backed authentication and
// application permissions. It is isolated from the broadcast production module.
package exampleapp

import (
	"errors"
	"net/http"
	"time"
)

// Options selects shared application state. All gateway processes must use the
// same database, namespace and key; stores are never replaced by per-process maps.
type Options struct {
	DatabasePath          string
	Key                   []byte
	CookieName, Namespace string
	Timeout               time.Duration
}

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
	if o.DatabasePath == "" || len(o.Key) != 32 || o.Timeout < 0 || (&http.Cookie{Name: o.CookieName, Value: "valid"}).Valid() != nil {
		return o, errors.New("example: invalid application options")
	}
	o.Key = append([]byte(nil), o.Key...)
	return o, nil
}
