package broadcast

import (
	"errors"
	"strconv"
	"time"

	"github.com/go-hypercube/go-hypercube/config"
)

// OptionsFromConfig reads only explicit BROADCAST_TIMEOUT and
// BROADCAST_MAX_EVENT_BYTES settings. It never reads environment variables.
// Missing settings select defaults; present invalid/empty/zero settings fail.
func OptionsFromConfig(c config.Config, p Publisher) (Options, error) {
	o := DefaultOptions()
	o.Publisher = p
	if nilValue(c) || nilValue(p) {
		return o, ErrInvalidOptions
	}
	var err error
	if o.Timeout, err = configDuration(c, "BROADCAST_TIMEOUT", o.Timeout); err != nil {
		return o, err
	}
	if o.MaxEventBytes, err = configInteger(c, "BROADCAST_MAX_EVENT_BYTES", o.MaxEventBytes); err != nil {
		return o, err
	}
	return o, nil
}

// FanoutOptionsFromConfig reads explicit shared BROADCAST_* fanout settings. A
// namespace is required; backend selection and TLS are application decisions.
func FanoutOptionsFromConfig(c config.Config) (FanoutOptions, error) {
	o := DefaultFanoutOptions()
	if nilValue(c) {
		return o, ErrInvalidOptions
	}
	ns, present := c.Lookup("BROADCAST_NAMESPACE")
	if !present {
		return o, configError(config.ErrMissingKey)
	}
	if !validName(ns, 64) {
		return o, configError(config.ErrInvalidValue)
	}
	o.Namespace = ns
	var err error
	if o.Timeout, err = configDuration(c, "BROADCAST_FANOUT_TIMEOUT", o.Timeout); err != nil {
		return o, err
	}
	for _, item := range []struct {
		key   string
		value *int
	}{{"BROADCAST_MAX_EVENT_BYTES", &o.MaxEventBytes}, {"BROADCAST_FANOUT_BUFFER_EVENTS", &o.BufferEvents}, {"BROADCAST_FANOUT_BUFFER_BYTES", &o.BufferBytes}} {
		if *item.value, err = configInteger(c, item.key, *item.value); err != nil {
			return o, err
		}
	}
	if o.BufferBytes < o.MaxEventBytes {
		return o, configError(config.ErrInvalidValue)
	}
	return o, nil
}

// configDuration distinguishes missing settings from explicit invalid values.
func configDuration(c config.Config, key string, fallback time.Duration) (time.Duration, error) {
	raw, ok := c.Lookup(key)
	if !ok {
		return fallback, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, configError(config.ErrInvalidValue)
	}
	return d, nil
}

// configInteger rejects overflow before conversion using the native int size.
func configInteger(c config.Config, key string, fallback int) (int, error) {
	raw, ok := c.Lookup(key)
	if !ok {
		return fallback, nil
	}
	n, err := strconv.ParseInt(raw, 10, strconv.IntSize)
	if err != nil || n <= 0 {
		return 0, configError(config.ErrInvalidValue)
	}
	return int(n), nil
}

// configError retains safe shared configuration sentinels, never raw values.
func configError(cause error) error { return errors.Join(ErrInvalidOptions, cause) }
