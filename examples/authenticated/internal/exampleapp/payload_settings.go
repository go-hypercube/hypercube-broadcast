package exampleapp

import (
	"fmt"
	"strconv"

	"github.com/go-hypercube/go-hypercube/config"
	payload "github.com/go-hypercube/go-hypercube/job/payload"
)

// payloadOptions derives job-purpose keys from APP_KEY and APP_PREVIOUS_KEYS.
func payloadOptions(c config.Config) (*payload.Protector, error) {
	var op payload.Options
	if c == nil {
		return payload.New(op)
	}
	if s, ok := c.Lookup("JOB_PAYLOAD_REQUIRE_ALL"); ok {
		v, err := strconv.ParseBool(s)
		if err != nil {
			return nil, fmt.Errorf("JOB_PAYLOAD_REQUIRE_ALL: %w", payload.ErrInvalidOptions)
		}
		op.RequireAll = v
	}
	masters, err := config.AppKeys(c)
	if err != nil {
		return nil, err
	}
	keys, err := masters.Derive("job-payload")
	if err != nil {
		return nil, err
	}
	return payload.FromKeys(keys, op.RequireAll)
}
