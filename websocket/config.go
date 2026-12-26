package websocket

import (
	"errors"
	"reflect"
	"strconv"
	"time"

	"github.com/go-hypercube/go-hypercube/config"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

type setting struct {
	key, field string
	duration   bool
}

func optionSettings() []setting {
	return []setting{
		{"PONG_TIMEOUT", "PongTimeout", true},
		{"HANDSHAKE_TIMEOUT", "HandshakeTimeout", true},
		{"MESSAGE_TIMEOUT", "MessageTimeout", true},
		{"CLOSE_TIMEOUT", "CloseTimeout", true},
		{"MAX_MESSAGE_BYTES", "MaxMessageBytes", false},
		{"MAX_RESULT_BYTES", "MaxResultBytes", false},
		{"INBOUND_BUFFER_MESSAGES", "InboundBufferMessages", false},
		{"INBOUND_BUFFER_BYTES", "InboundBufferBytes", false},
		{"INBOUND_MESSAGES_PER_SECOND", "InboundMessagesPerSecond", false},
		{"INBOUND_BURST", "InboundBurst", false},
		{"RECHECK_INTERVAL", "RecheckInterval", true},
		{"CALLBACK_TIMEOUT", "CallbackTimeout", true},
		{"HEARTBEAT_INTERVAL", "HeartbeatInterval", true},
		{"WRITE_TIMEOUT", "WriteTimeout", true},
		{"MAX_CONNECTION_LIFETIME", "MaxConnectionLifetime", true},
		{"SHUTDOWN_TIMEOUT", "ShutdownTimeout", true},
		{"RECONNECT_MIN_DELAY", "ReconnectMinDelay", true},
		{"RECONNECT_MAX_DELAY", "ReconnectMaxDelay", true},
		{"RETRY_INTERVAL", "RetryInterval", true},
		{"MAX_EVENT_BYTES", "MaxEventBytes", false},
		{"CLIENT_BUFFER_EVENTS", "ClientBufferEvents", false},
		{"CLIENT_BUFFER_BYTES", "ClientBufferBytes", false},
		{"MAX_CONNECTIONS", "MaxConnections", false},
		{"MAX_CONNECTIONS_PER_IDENTITY", "MaxConnectionsPerIdentity", false},
		{"MAX_CHANNELS_PER_CONNECTION", "MaxChannelsPerConnection", false},
		{"MAX_ACTIVE_CHANNELS", "MaxActiveChannels", false},
		{"MAX_URL_BYTES", "MaxURLBytes", false},
	}
}

// OptionsFromConfig parses only explicit BROADCAST_WS_* data settings. Missing
// selects defaults; present empty/zero/negative values fail. Inject callbacks
// before New. It performs no I/O and never reads process environment variables.
func OptionsFromConfig(c config.Config) (Options, error) {
	o := DefaultOptions()
	bad := errors.Join(broadcast.ErrInvalidOptions, config.ErrInvalidValue)
	if c == nil {
		return o, broadcast.ErrInvalidOptions
	}
	v := reflect.ValueOf(c)
	switch v.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Interface, reflect.Func, reflect.Chan, reflect.Slice:
		if v.IsNil() {
			return o, broadcast.ErrInvalidOptions
		}
	}
	fields := reflect.ValueOf(&o).Elem()
	for _, s := range optionSettings() {
		raw, ok := c.Lookup("BROADCAST_WS_" + s.key)
		if !ok {
			continue
		}
		var n int64
		var err error
		if s.duration {
			var d time.Duration
			d, err = time.ParseDuration(raw)
			n = int64(d)
		} else {
			n, err = strconv.ParseInt(raw, 10, strconv.IntSize)
		}
		if err != nil || n <= 0 {
			return o, bad
		}
		fields.FieldByName(s.field).SetInt(n)
	}
	if raw, ok := c.Lookup("BROADCAST_WS_REAUTHORIZATION"); ok {
		if raw == "" {
			return o, bad
		}
		o.Reauthorization = ReauthorizationMode(raw)
	}
	normalized, err := normalizeSettings(o)
	if err != nil {
		return o, bad
	}
	return normalized, nil
}
