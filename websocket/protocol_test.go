package websocket

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/config"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

type settings map[string]string

func (s settings) Lookup(k string) (string, bool)  { v, ok := s[k]; return v, ok }
func (s settings) ReadString(k string) string      { return s[k] }
func (settings) ReadInt(string) (int64, error)     { return 0, config.ErrMissingKey }
func (settings) ReadFloat(string) (float64, error) { return 0, config.ErrMissingKey }
func policies() Options {
	return Options{Authenticate: func(context.Context, *http.Request) (Identity, error) { return Identity{Subject: "user"}, nil }, Authorize: func(context.Context, Identity, string) error { return nil }}
}

func TestWebSocketOptions(t *testing.T) {
	d := DefaultOptions()
	want := Options{Reauthorization: ReauthorizeEveryEvent, RecheckInterval: 30 * time.Second, CallbackTimeout: 5 * time.Second, HeartbeatInterval: 15 * time.Second, PongTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, HandshakeTimeout: 10 * time.Second, MessageTimeout: 10 * time.Second, CloseTimeout: time.Second, MaxConnectionLifetime: 30 * time.Minute, ShutdownTimeout: 10 * time.Second, ReconnectMinDelay: 250 * time.Millisecond, ReconnectMaxDelay: 30 * time.Second, RetryInterval: 3 * time.Second, MaxEventBytes: 65536, MaxMessageBytes: 65536, MaxResultBytes: 65536, ClientBufferEvents: 64, ClientBufferBytes: 1048576, InboundBufferMessages: 32, InboundBufferBytes: 1048576, InboundMessagesPerSecond: 20, InboundBurst: 40, MaxConnections: 256, MaxConnectionsPerIdentity: 8, MaxChannelsPerConnection: 32, MaxActiveChannels: 1024, MaxURLBytes: 8192}
	if !reflect.DeepEqual(d, want) {
		t.Fatalf("defaults: %+v", d)
	}
	if _, err := normalize(policies()); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*Options){func(o *Options) { o.Authenticate = nil }, func(o *Options) { o.Authorize = nil }, func(o *Options) { o.Handler = MessageHandlerFunc(nil) }, func(o *Options) {
		o.Handler = MessageHandlerFunc(func(context.Context, Identity, Request) (json.RawMessage, error) { return nil, nil })
	}, func(o *Options) { o.AuthorizeMessage = func(context.Context, Identity, Request) error { return nil } }, func(o *Options) { o.PongTimeout = time.Hour }, func(o *Options) { o.InboundBufferBytes = 1 }, func(o *Options) { o.ClientBufferBytes = 1 }, func(o *Options) { o.ReconnectMinDelay = time.Hour }, func(o *Options) { o.MaxChannelsPerConnection = math.MaxInt }, func(o *Options) { o.MaxEventBytes = math.MaxInt }, func(o *Options) { o.Reauthorization = "invalid" }} {
		o := policies()
		change(&o)
		if _, err := normalize(o); !errors.Is(err, broadcast.ErrInvalidOptions) {
			t.Fatalf("accepted invalid %+v: %v", o, err)
		}
	}
	for _, s := range optionSettings() {
		o := policies()
		reflect.ValueOf(&o).Elem().FieldByName(s.field).SetInt(-1)
		if _, err := normalize(o); err == nil {
			t.Fatal(s.field)
		}
	}
	if n, err := controlLimit(32); err != nil || n != 8192 {
		t.Fatal(n, err)
	}
	if n, err := controlLimit(64); err != nil || n != 13248 {
		t.Fatal(n, err)
	}
}

func TestWebSocketConfig(t *testing.T) {
	d := DefaultOptions()
	got, err := OptionsFromConfig(settings{})
	if err != nil || !reflect.DeepEqual(got, d) {
		t.Fatal(got, err)
	}
	for _, s := range optionSettings() {
		for _, bad := range []string{"", "0", "-1", "secret", "99999999999999999999999"} {
			if _, err := OptionsFromConfig(settings{"BROADCAST_WS_" + s.key: bad}); !errors.Is(err, broadcast.ErrInvalidOptions) || !errors.Is(err, config.ErrInvalidValue) {
				t.Fatalf("%s=%s: %v", s.key, bad, err)
			}
		}
	}
	got, err = OptionsFromConfig(settings{"BROADCAST_WS_MESSAGE_TIMEOUT": "17s", "BROADCAST_WS_MAX_MESSAGE_BYTES": "1234", "BROADCAST_WS_INBOUND_MESSAGES_PER_SECOND": "9", "BROADCAST_WS_REAUTHORIZATION": "periodic"})
	if err != nil || got.MessageTimeout != 17*time.Second || got.MaxMessageBytes != 1234 || got.InboundMessagesPerSecond != 9 || got.Reauthorization != ReauthorizePeriodic {
		t.Fatal(got, err)
	}
	for _, c := range []config.Config{nil, settings(nil), settings{"BROADCAST_WS_REAUTHORIZATION": ""}, settings{"BROADCAST_WS_REAUTHORIZATION": "bad"}} {
		if _, err := OptionsFromConfig(c); err == nil {
			t.Fatal("accepted invalid config")
		}
	}
}

func TestProtocolEnvelopeAndSequence(t *testing.T) {
	for _, raw := range []string{`{"type":"request","id":"1","action":"chat.send","data":null}`, `{"type":"subscribe","id":"1","channels":["room.7","room.7"]}`, `{"type":"unsubscribe","id":"1","channels":["room.7"]}`} {
		c, err := decodeCommand([]byte(raw), 1, DefaultOptions())
		if err != nil || c.ID != "1" {
			t.Fatal(c, err)
		}
	}
	for _, id := range []string{"0", "01", "+1", "-1", "1.0", "1e0", "9007199254740992", "9999999999999999999999"} {
		raw := `{"type":"request","id":"` + id + `","action":"a","data":null}`
		if _, err := decodeCommand([]byte(raw), 1, DefaultOptions()); err == nil {
			t.Fatal(id)
		}
	}
	for _, next := range []uint64{0, 2, 9007199254740992} {
		if _, err := decodeCommand([]byte(`{"type":"request","id":"1","action":"a","data":null}`), next, DefaultOptions()); err == nil {
			t.Fatal(next)
		}
	}
	if _, err := decodeCommand([]byte(`{"type":"request","id":"9007199254740991","action":"a","data":null}`), 9007199254740991, DefaultOptions()); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{`null`, `[]`, `{}`, `{"type":"broadcast","id":"1"}`, `{"type":"request","id":1,"action":"a","data":null}`, `{"type":"request","id":"1","action":"a"}`, `{"type":"request","id":"1","action":"a","data":null,"subject":"forged"}`, `{"type":"request","id":"1","action":"*","data":null}`, `{"type":"request","id":"1","action":null,"data":null}`, `{"type":"subscribe","id":"1","channels":null}`, `{"type":"subscribe","id":"1","channels":[]}`, `{"type":"subscribe","id":"1","channels":["*"]}`, `{"type":"request","id":"1","action":"a","data":null} {}`} {
		if _, err := decodeCommand([]byte(raw), 1, DefaultOptions()); !errors.Is(err, ErrInvalidMessage) {
			t.Fatalf("accepted %s: %v", raw, err)
		}
	}
}

func TestProtocolDuplicateFields(t *testing.T) {
	for _, raw := range []string{`{"type":"request","type":"request","id":"1","action":"a","data":null}`, `{"type":"request","id":"1","\u0069d":"1","action":"a","data":null}`, `{"type":"request","id":"1","action":"a","data":{"x":1,"x":2}}`} {
		if _, err := decodeCommand([]byte(raw), 1, DefaultOptions()); err == nil {
			t.Fatal(raw)
		}
	}
}

func TestProtocolSizeAndUTF8(t *testing.T) {
	raw := []byte(`{"type":"request","id":"1","action":"a","data":"é"}`)
	o := DefaultOptions()
	o.MaxMessageBytes = len(raw)
	if _, err := decodeCommand(raw, 1, o); err != nil {
		t.Fatal(err)
	}
	o.MaxMessageBytes--
	if _, err := decodeCommand(raw, 1, o); err == nil {
		t.Fatal("oversize")
	}
	raw[len(raw)-3] = 0xff
	if _, err := decodeCommand(raw, 1, DefaultOptions()); err == nil {
		t.Fatal("UTF8")
	}
	for _, result := range []json.RawMessage{nil, []byte(`{`), {0xff}} {
		if _, err := encodeResult("1", result, 65536); err == nil {
			t.Fatal("bad result")
		}
	}
	frame, err := encodeResult("1", []byte(`null`), 38)
	if err != nil || string(frame) != `{"type":"result","id":"1","data":null}` {
		t.Fatal(string(frame), err)
	}
	if _, err := encodeResult("1", []byte(`null`), 37); err == nil {
		t.Fatal("result envelope bound")
	}
}

func TestClientErrorSanitization(t *testing.T) {
	for _, err := range []error{errors.New("secret credential"), &ClientError{Code: "Invalid", Message: "secret credential"}, &ClientError{Code: "bad", Message: strings.Repeat("x", 257)}, &ClientError{Code: "bad", Message: string([]byte{255})}, (*ClientError)(nil)} {
		frame := encodeError("1", err, 65536)
		if strings.Contains(string(frame), "secret") || strings.Contains(string(frame), "Invalid") || !json.Valid(frame) {
			t.Fatal(string(frame))
		}
	}
	frame := encodeError("1", &ClientError{Code: "bad_text", Message: "Choose text"}, 65536)
	if string(frame) != `{"type":"error","id":"1","error":{"code":"bad_text","message":"Choose text","outcome":"rejected"}}` {
		t.Fatal(string(frame))
	}
	if frame := encodeError("1", errors.New("secret"), 1); frame != nil {
		t.Fatal("oversize error")
	}
}

func TestProtocolRejectsCaseAliases(t *testing.T) {
	for _, raw := range []string{`{"Type":"request","id":"1","action":"a","data":null}`, `{"type":"request","ID":"1","action":"a","data":null}`, `{"type":"request","id":"1","Action":"a","data":null}`, `{"type":"request","id":"1","action":"a","Data":null}`, `{"type":"subscribe","id":"1","Channels":["room.1"]}`} {
		if _, err := decodeCommand([]byte(raw), 1, DefaultOptions()); err == nil {
			t.Fatal("noncanonical field accepted", raw)
		}
	}
}

func TestClientErrorPrintableText(t *testing.T) {
	err := &ClientError{Code: "invalid_text", Message: "first\nsecond\r\x1b"}
	if strings.ContainsAny(err.Error(), "\n\r\x1b") {
		t.Fatal("unescaped control character in printable error")
	}
}
