package sse

import (
	"context"
	"net/http"
	"reflect"
	"time"

	"github.com/go-hypercube/go-hypercube/observe"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/gateway"
)

// Options bounds each stream and gateway. Zero data settings select defaults;
// callbacks are mandatory in New and are never supplied by configuration.
type Options struct {
	// Instrumentation receives value-only gateway processing and delivery telemetry.
	Instrumentation                                      observe.Instrumentation
	Authenticate                                         AuthenticateFunc
	Authorize                                            AuthorizeFunc
	CheckOrigin                                          func(context.Context, *http.Request) error
	OnHealth                                             func(context.Context, Health)
	Reauthorization                                      ReauthorizationMode
	RecheckInterval, CallbackTimeout                     time.Duration
	HeartbeatInterval, WriteTimeout                      time.Duration
	MaxConnectionLifetime, ShutdownTimeout               time.Duration
	ReconnectMinDelay, ReconnectMaxDelay                 time.Duration
	RetryInterval                                        time.Duration
	MaxEventBytes, ClientBufferEvents, ClientBufferBytes int
	MaxConnections, MaxConnectionsPerIdentity            int
	MaxChannelsPerConnection, MaxActiveChannels          int
	MaxURLBytes                                          int
}

// DefaultOptions supplies bounded data settings, without application callbacks.
func DefaultOptions() Options {
	return Options{Reauthorization: ReauthorizeEveryEvent, RecheckInterval: 30 * time.Second, CallbackTimeout: 5 * time.Second, HeartbeatInterval: 15 * time.Second, WriteTimeout: 5 * time.Second, MaxConnectionLifetime: 30 * time.Minute, ShutdownTimeout: 10 * time.Second, ReconnectMinDelay: 250 * time.Millisecond, ReconnectMaxDelay: 30 * time.Second, RetryInterval: 3 * time.Second, MaxEventBytes: 65536, ClientBufferEvents: 64, ClientBufferBytes: 1048576, MaxConnections: 256, MaxConnectionsPerIdentity: 8, MaxChannelsPerConnection: 32, MaxActiveChannels: 1024, MaxURLBytes: 8192}
}

func normalize(o Options) (Options, error) {
	d := DefaultOptions()
	v, defaults := reflect.ValueOf(&o).Elem(), reflect.ValueOf(d)
	for _, s := range numericOptionFields() {
		f := v.FieldByName(s)
		if f.Int() < 0 {
			return o, broadcast.ErrInvalidOptions
		}
		if f.Int() == 0 {
			f.Set(defaults.FieldByName(s))
		}
	}
	if o.Reauthorization == "" {
		o.Reauthorization = d.Reauthorization
	}
	switch o.Reauthorization {
	case ReauthorizeEveryEvent, ReauthorizePeriodic, ReauthorizeOnConnect:
	default:
		return o, broadcast.ErrInvalidOptions
	}
	if o.RetryInterval < time.Millisecond || o.ReconnectMinDelay > o.ReconnectMaxDelay || o.ClientBufferBytes < o.MaxEventBytes {
		return o, broadcast.ErrInvalidOptions
	}
	return o, nil
}

func (o Options) common() gateway.Options {
	return gateway.Options{Instrumentation: o.Instrumentation, Authenticate: o.Authenticate, Authorize: o.Authorize, CheckOrigin: o.CheckOrigin, OnHealth: o.OnHealth, Reauthorization: o.Reauthorization, RecheckInterval: o.RecheckInterval, CallbackTimeout: o.CallbackTimeout, MaxConnectionLifetime: o.MaxConnectionLifetime, ShutdownTimeout: o.ShutdownTimeout, ReconnectMinDelay: o.ReconnectMinDelay, ReconnectMaxDelay: o.ReconnectMaxDelay, OperationTimeout: o.CallbackTimeout, MaxEventBytes: o.MaxEventBytes, ClientBufferEvents: o.ClientBufferEvents, ClientBufferBytes: o.ClientBufferBytes, MaxConnections: o.MaxConnections, MaxConnectionsPerIdentity: o.MaxConnectionsPerIdentity, MaxChannelsPerConnection: o.MaxChannelsPerConnection, MaxActiveChannels: o.MaxActiveChannels, MaxURLBytes: o.MaxURLBytes}
}
