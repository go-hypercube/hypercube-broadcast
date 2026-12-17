package broadcast

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/config"
)

// settings supplies explicit values without reading the process environment.
type settings map[string]string

func (s settings) Lookup(k string) (string, bool)  { v, ok := s[k]; return v, ok }
func (s settings) ReadString(k string) string      { return s[k] }
func (settings) ReadInt(string) (int64, error)     { return 0, config.ErrMissingKey }
func (settings) ReadFloat(string) (float64, error) { return 0, config.ErrMissingKey }

func TestBroadcastConfiguration(t *testing.T) {
	p := PublisherFunc(func(context.Context, Event) error { return nil })
	o, err := OptionsFromConfig(settings{}, p)
	if err != nil || o.Timeout != 10*time.Second || o.MaxEventBytes != 65536 {
		t.Fatalf("defaults: %+v %v", o, err)
	}
	fo, err := FanoutOptionsFromConfig(settings{"BROADCAST_NAMESPACE": "app"})
	if err != nil || fo.BufferEvents != 256 || fo.BufferBytes != 4194304 || fo.Timeout != 10*time.Second {
		t.Fatalf("fanout defaults: %+v %v", fo, err)
	}
	fo, err = FanoutOptionsFromConfig(settings{"BROADCAST_NAMESPACE": "app", "BROADCAST_FANOUT_TIMEOUT": "2s", "BROADCAST_MAX_EVENT_BYTES": "1000", "BROADCAST_FANOUT_BUFFER_BYTES": "2000", "BROADCAST_FANOUT_BUFFER_EVENTS": "2"})
	if err != nil || fo.Timeout != 2*time.Second || fo.MaxEventBytes != 1000 || fo.BufferBytes != 2000 || fo.BufferEvents != 2 {
		t.Fatalf("explicit settings: %+v %v", fo, err)
	}
	for _, key := range []string{"BROADCAST_TIMEOUT", "BROADCAST_MAX_EVENT_BYTES", "BROADCAST_FANOUT_TIMEOUT", "BROADCAST_FANOUT_BUFFER_EVENTS", "BROADCAST_FANOUT_BUFFER_BYTES"} {
		for _, bad := range []string{"", "0", "-1", "0s", "-1s", "private-input", "999999999999999999999999999999999"} {
			c := settings{"BROADCAST_NAMESPACE": "app", key: bad}
			var err error
			if key == "BROADCAST_TIMEOUT" {
				_, err = OptionsFromConfig(c, p)
			} else {
				_, err = FanoutOptionsFromConfig(c)
			}
			if !errors.Is(err, ErrInvalidOptions) || !errors.Is(err, config.ErrInvalidValue) {
				t.Fatalf("%s accepted %q: %v", key, bad, err)
			}
			if bad == "private-input" && strings.Contains(err.Error(), bad) {
				t.Fatal("config value leaked")
			}
		}
	}
	for _, c := range []config.Config{nil, settings(nil)} {
		if _, err = OptionsFromConfig(c, p); !errors.Is(err, ErrInvalidOptions) {
			t.Fatal(err)
		}
		if _, err = FanoutOptionsFromConfig(c); !errors.Is(err, ErrInvalidOptions) {
			t.Fatal(err)
		}
	}
	if _, err = FanoutOptionsFromConfig(settings{}); !errors.Is(err, config.ErrMissingKey) {
		t.Fatal(err)
	}
	for _, p := range []Publisher{nil, (*nilPublisher)(nil), PublisherFunc(nil)} {
		if _, err = NewService(Options{Publisher: p}); !errors.Is(err, ErrInvalidOptions) {
			t.Fatal(err)
		}
		if _, err = OptionsFromConfig(settings{}, p); !errors.Is(err, ErrInvalidOptions) {
			t.Fatal(err)
		}
	}
	for _, o := range []Options{{Publisher: p, Timeout: -1}, {Publisher: p, MaxEventBytes: -1}} {
		if _, err = NewService(o); !errors.Is(err, ErrInvalidOptions) {
			t.Fatal(err)
		}
	}
	for _, o := range []FanoutOptions{{}, {Namespace: "bad*"}, {Namespace: "app", Timeout: -1}, {Namespace: "app", BufferEvents: -1}, {Namespace: "app", BufferBytes: 65535}, {Namespace: "app", MaxEventBytes: -1}} {
		if _, err = o.Normalize(); !errors.Is(err, ErrInvalidOptions) {
			t.Fatalf("accepted %+v", o)
		}
	}
	if _, err = (FanoutOptions{Namespace: "app"}).Normalize(); err != nil {
		t.Fatal(err)
	}
}
