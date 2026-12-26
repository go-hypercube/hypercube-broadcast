package sse

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/config"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
)

type settings map[string]string

func (s settings) Lookup(k string) (string, bool)  { v, ok := s[k]; return v, ok }
func (s settings) ReadString(k string) string      { return s[k] }
func (settings) ReadInt(string) (int64, error)     { return 0, config.ErrMissingKey }
func (settings) ReadFloat(string) (float64, error) { return 0, config.ErrMissingKey }

func policies() Options {
	return Options{Authenticate: func(context.Context, *http.Request) (Identity, error) { return Identity{Subject: "trusted"}, nil }, Authorize: func(context.Context, Identity, string) error { return nil }}
}

func TestSSEOptionsAndConfig(t *testing.T) {
	d := DefaultOptions()
	want := Options{Reauthorization: ReauthorizeEveryEvent, RecheckInterval: 30 * time.Second, CallbackTimeout: 5 * time.Second, HeartbeatInterval: 15 * time.Second, WriteTimeout: 5 * time.Second, MaxConnectionLifetime: 30 * time.Minute, ShutdownTimeout: 10 * time.Second, ReconnectMinDelay: 250 * time.Millisecond, ReconnectMaxDelay: 30 * time.Second, RetryInterval: 3 * time.Second, MaxEventBytes: 65536, ClientBufferEvents: 64, ClientBufferBytes: 1048576, MaxConnections: 256, MaxConnectionsPerIdentity: 8, MaxChannelsPerConnection: 32, MaxActiveChannels: 1024, MaxURLBytes: 8192}
	if !reflect.DeepEqual(d, want) {
		t.Fatalf("defaults: %+v", d)
	}
	got, err := OptionsFromConfig(settings{})
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("config defaults: %+v %v", got, err)
	}
	typ := reflect.TypeFor[Options]()
	for _, key := range []string{"RECHECK_INTERVAL", "CALLBACK_TIMEOUT", "HEARTBEAT_INTERVAL", "WRITE_TIMEOUT", "MAX_CONNECTION_LIFETIME", "SHUTDOWN_TIMEOUT", "RECONNECT_MIN_DELAY", "RECONNECT_MAX_DELAY", "RETRY_INTERVAL", "MAX_EVENT_BYTES", "CLIENT_BUFFER_EVENTS", "CLIENT_BUFFER_BYTES", "MAX_CONNECTIONS", "MAX_CONNECTIONS_PER_IDENTITY", "MAX_CHANNELS_PER_CONNECTION", "MAX_ACTIVE_CHANNELS", "MAX_URL_BYTES"} {
		for _, bad := range []string{"", "0", "-1", "secret", "999999999999999999999999999999999"} {
			_, err = OptionsFromConfig(settings{"BROADCAST_SSE_" + key: bad})
			if !errors.Is(err, broadcast.ErrInvalidOptions) || !errors.Is(err, config.ErrInvalidValue) {
				t.Fatalf("%s=%q: %v", key, bad, err)
			}
		}
	}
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
	if _, err = OptionsFromConfig(nil); !errors.Is(err, broadcast.ErrInvalidOptions) {
		t.Fatal(err)
	}
	if _, err = OptionsFromConfig(settings(nil)); !errors.Is(err, broadcast.ErrInvalidOptions) {
		t.Fatal(err)
	}
	if _, err = New(nil, policies()); !errors.Is(err, broadcast.ErrInvalidOptions) {
		t.Fatal(err)
	}
}

func TestSSEExplicitConfiguration(t *testing.T) {
	c := settings{"BROADCAST_SSE_REAUTHORIZATION": "periodic", "BROADCAST_SSE_RECHECK_INTERVAL": "1s", "BROADCAST_SSE_CALLBACK_TIMEOUT": "2s", "BROADCAST_SSE_HEARTBEAT_INTERVAL": "3s", "BROADCAST_SSE_WRITE_TIMEOUT": "4s", "BROADCAST_SSE_MAX_CONNECTION_LIFETIME": "5s", "BROADCAST_SSE_SHUTDOWN_TIMEOUT": "6s", "BROADCAST_SSE_RECONNECT_MIN_DELAY": "7s", "BROADCAST_SSE_RECONNECT_MAX_DELAY": "8s", "BROADCAST_SSE_RETRY_INTERVAL": "9ms", "BROADCAST_SSE_MAX_EVENT_BYTES": "10", "BROADCAST_SSE_CLIENT_BUFFER_EVENTS": "11", "BROADCAST_SSE_CLIENT_BUFFER_BYTES": "12", "BROADCAST_SSE_MAX_CONNECTIONS": "13", "BROADCAST_SSE_MAX_CONNECTIONS_PER_IDENTITY": "14", "BROADCAST_SSE_MAX_CHANNELS_PER_CONNECTION": "15", "BROADCAST_SSE_MAX_ACTIVE_CHANNELS": "16", "BROADCAST_SSE_MAX_URL_BYTES": "17"}
	want := Options{Reauthorization: ReauthorizePeriodic, RecheckInterval: time.Second, CallbackTimeout: 2 * time.Second, HeartbeatInterval: 3 * time.Second, WriteTimeout: 4 * time.Second, MaxConnectionLifetime: 5 * time.Second, ShutdownTimeout: 6 * time.Second, ReconnectMinDelay: 7 * time.Second, ReconnectMaxDelay: 8 * time.Second, RetryInterval: 9 * time.Millisecond, MaxEventBytes: 10, ClientBufferEvents: 11, ClientBufferBytes: 12, MaxConnections: 13, MaxConnectionsPerIdentity: 14, MaxChannelsPerConnection: 15, MaxActiveChannels: 16, MaxURLBytes: 17}
	got, err := OptionsFromConfig(c)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("%+v %v", got, err)
	}
	for _, mode := range []string{"", "bad"} {
		if _, err = OptionsFromConfig(settings{"BROADCAST_SSE_REAUTHORIZATION": mode}); !errors.Is(err, config.ErrInvalidValue) {
			t.Fatal(err)
		}
	}
}
