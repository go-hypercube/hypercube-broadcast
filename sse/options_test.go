package sse

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
)

func policies() Options {
	return Options{Authenticate: func(context.Context, *http.Request) (Identity, error) { return Identity{Subject: "trusted"}, nil }, Authorize: func(context.Context, Identity, string) error { return nil }}
}

func TestSSEOptionsAndConfig(t *testing.T) {
	d := DefaultOptions()
	want := Options{Reauthorization: ReauthorizeEveryEvent, RecheckInterval: 30 * time.Second, CallbackTimeout: 5 * time.Second, HeartbeatInterval: 15 * time.Second, WriteTimeout: 5 * time.Second, MaxConnectionLifetime: 30 * time.Minute, ShutdownTimeout: 10 * time.Second, ReconnectMinDelay: 250 * time.Millisecond, ReconnectMaxDelay: 30 * time.Second, RetryInterval: 3 * time.Second, MaxEventBytes: 65536, ClientBufferEvents: 64, ClientBufferBytes: 1048576, MaxConnections: 256, MaxConnectionsPerIdentity: 8, MaxChannelsPerConnection: 32, MaxActiveChannels: 1024, MaxURLBytes: 8192}
	if !reflect.DeepEqual(d, want) {
		t.Fatalf("defaults: %+v", d)
	}
	var err error
	typ := reflect.TypeFor[Options]()
	for _, field := range []string{"RecheckInterval", "CallbackTimeout", "HeartbeatInterval", "WriteTimeout", "MaxConnectionLifetime", "ShutdownTimeout", "ReconnectMinDelay", "ReconnectMaxDelay", "RetryInterval", "MaxEventBytes", "ClientBufferEvents", "ClientBufferBytes", "MaxConnections", "MaxConnectionsPerIdentity", "MaxChannelsPerConnection", "MaxActiveChannels", "MaxURLBytes"} {
		if _, ok := typ.FieldByName(field); !ok {
			t.Fatal(field)
		}
		o := policies()
		reflect.ValueOf(&o).Elem().FieldByName(field).SetInt(-1)
		if _, err = New(testkit.NewFanout(), o); !errors.Is(err, broadcast.ErrInvalidOptions) {
			t.Fatalf("negative %s: %v", field, err)
		}
	}
	for _, o := range []Options{{}, {Authenticate: policies().Authenticate}, {Authorize: policies().Authorize}} {
		if _, err = New(testkit.NewFanout(), o); !errors.Is(err, broadcast.ErrInvalidOptions) {
			t.Fatal(err)
		}
	}
	for _, change := range []func(*Options){func(o *Options) { o.Reauthorization = "bad" }, func(o *Options) { o.RetryInterval = time.Nanosecond }, func(o *Options) { o.ClientBufferBytes = 1 }, func(o *Options) { o.ReconnectMinDelay = time.Hour }} {
		o := policies()
		change(&o)
		if _, err = New(testkit.NewFanout(), o); !errors.Is(err, broadcast.ErrInvalidOptions) {
			t.Fatal(err)
		}
	}
	if _, err = New(nil, policies()); !errors.Is(err, broadcast.ErrInvalidOptions) {
		t.Fatal(err)
	}
}
