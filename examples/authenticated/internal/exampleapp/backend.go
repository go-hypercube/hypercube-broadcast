package exampleapp

import (
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	memory "github.com/go-hypercube/hypercube-broadcast-memory"
	nats "github.com/go-hypercube/hypercube-broadcast-nats"
	redis "github.com/go-hypercube/hypercube-broadcast-redis"
	valkey "github.com/go-hypercube/hypercube-broadcast-valkey"
	natssdk "github.com/nats-io/nats.go"
	redissdk "github.com/redis/go-redis/v9"
	valkeysdk "github.com/valkey-io/valkey-go"
)

// Memory constructs the explicitly selected single-process demonstration driver.
func Memory(namespace string) (broadcast.Fanout, error) {
	return memory.New(broadcast.FanoutOptions{Namespace: namespace})
}

// BackendOptions is explicit example configuration, not a production fallback.
type BackendOptions struct {
	Driver, Address, Namespace, Username, Password string
	Timeout                                        time.Duration
}

// NewBackend selects exactly one shared driver. Constructors validate without I/O;
// publishers submit once, and each process owns and closes its returned fanout.
func NewBackend(o BackendOptions) (broadcast.Fanout, error) {
	limits := broadcast.FanoutOptions{Namespace: o.Namespace, Timeout: o.Timeout}
	switch o.Driver {
	case "redis":
		return redis.New(redis.Options{Fanout: limits, ClientOptions: redissdk.Options{Addr: o.Address, Username: o.Username, Password: o.Password}})
	case "valkey":
		return valkey.New(valkey.Options{Fanout: limits, ClientOptions: valkeysdk.ClientOption{InitAddress: []string{o.Address}, Username: o.Username, Password: o.Password}})
	case "nats":
		return nats.New(nats.Options{Fanout: limits, ClientOptions: natssdk.Options{Url: o.Address, User: o.Username, Password: o.Password}})
	default:
		return nil, broadcast.ErrInvalidOptions
	}
}
