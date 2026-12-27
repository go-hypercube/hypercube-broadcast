package exampleapp

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/go-hypercube/go-hypercube/app"
	"github.com/go-hypercube/go-hypercube/config"
	"github.com/go-hypercube/go-hypercube/web"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/broadcastplugin"
	"github.com/go-hypercube/hypercube-broadcast/sse"
	ws "github.com/go-hypercube/hypercube-broadcast/websocket"
	memoryqueue "github.com/go-hypercube/hypercube-queue-memory"
)

type emptyConfig struct{}

func (emptyConfig) Lookup(string) (string, bool)      { return "", false }
func (emptyConfig) ReadString(string) string          { return "" }
func (emptyConfig) ReadInt(string) (int64, error)     { return 0, config.ErrMissingKey }
func (emptyConfig) ReadFloat(string) (float64, error) { return 0, config.ErrMissingKey }

type commandOptions struct {
	transport                    string
	applicationNamespace         string
	backend                      BackendOptions
	db, listen                   string
	seed                         bool
	heartbeat, recheck, lifetime time.Duration
}

func commandFlags(fs *flag.FlagSet) *commandOptions {
	o := &commandOptions{}
	fs.StringVar(&o.transport, "transport", "sse", "sse, websocket or both (plugin or standalone)")
	fs.StringVar(&o.backend.Driver, "driver", os.Getenv("BROADCAST_DRIVER"), "explicit redis, valkey or nats driver")
	fs.StringVar(&o.backend.Address, "endpoint", os.Getenv("BROADCAST_ENDPOINT"), "explicit backend endpoint")
	fs.StringVar(&o.backend.Namespace, "namespace", "broadcast-example", "shared broadcast namespace")
	o.backend.Username = os.Getenv("BROADCAST_USERNAME")
	o.backend.Password = os.Getenv("BROADCAST_PASSWORD")
	o.backend.Timeout = 5 * time.Second
	fs.StringVar(&o.applicationNamespace, "app-namespace", "broadcast-example", "shared authoritative session and rate-limit namespace")
	fs.StringVar(&o.db, "db", "broadcast-example.sqlite", "shared SQLite/WAL application records")
	fs.StringVar(&o.listen, "listen", "127.0.0.1:8081", "local HTTP listener")
	fs.BoolVar(&o.seed, "seed", false, "seed two accounts using BROADCAST_EXAMPLE_PASSWORD")
	fs.DurationVar(&o.heartbeat, "heartbeat", 15*time.Second, "SSE heartbeat interval")
	fs.DurationVar(&o.recheck, "recheck", 30*time.Second, "all-channel policy recheck interval")
	fs.DurationVar(&o.lifetime, "lifetime", 30*time.Minute, "maximum connection lifetime")
	return o
}

func closeContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 10*time.Second)
}

// RunServer owns application records, borrowed fanout, and either native HTTP or
// the optional plugin. Plugin mode passes the SAME explicit lifetime to Run.
func RunServer(parent context.Context, args []string, pluginMode bool) error {
	return runServer(parent, args, pluginMode, false)
}

// RunWebSocketServer serves the independently runnable cookie/native bearer/
// browser ticket example, using the same authoritative app and shared backend.
func RunWebSocketServer(parent context.Context, args []string) error {
	return runServer(parent, args, false, true)
}

func runServer(parent context.Context, args []string, pluginMode, websocketMode bool) (result error) {
	fs := flag.NewFlagSet("sse-example", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	o := commandFlags(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if o.transport != "sse" && o.transport != "websocket" && o.transport != "both" {
		return errors.New("example: invalid transport")
	}
	mixedMode := o.transport == "both"
	websocketMode = websocketMode || o.transport == "websocket" || mixedMode
	key, err := base64.StdEncoding.DecodeString(os.Getenv("BROADCAST_EXAMPLE_KEY"))
	if err != nil {
		return errors.New("example: invalid key configuration")
	}
	life, cancelLife := context.WithCancel(parent)
	defer cancelLife()
	cfg, err := config.NewEnvConfig("")
	if err != nil {
		return err
	}
	notifications, protector, err := notificationConfig(cfg)
	if err != nil {
		return err
	}
	application, err := Open(life, Options{DatabasePath: o.db, Key: key, Namespace: o.applicationNamespace, Notifications: notifications, JobPayloadEncryption: protector})
	if err != nil {
		return err
	}
	fanout, err := NewBackend(o.backend)
	if err != nil {
		_ = application.Close()
		return err
	}
	notificationCtx, cancelNotifications := context.WithCancel(life)
	notificationDone := make(chan struct{})
	var notificationErr error
	go func() {
		defer close(notificationDone)
		notificationErr = application.RunNotifications(notificationCtx)
		if notificationCtx.Err() == nil {
			cancelLife()
		}
	}()
	// joinNotifications returns only join failures; a worker failure is propagated
	// by the final defer after resources have safely been released.
	joinNotifications := func(ctx context.Context) error {
		cancelNotifications()
		select {
		case <-notificationDone:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	defer func() {
		cancelLife()
		ctx, stop := closeContext()
		defer stop()
		if err := joinNotifications(ctx); err != nil {
			result = errors.Join(result, err)
		} else {
			result = errors.Join(result, notificationErr)
		}
	}()
	// On an honest timeout, keep resources retained until their borrowers actually
	// stop. Protected framework ErrHandlersRunning must never release live stores.
	cleanup := func() error {
		ctx, cancel := closeContext()
		defer cancel()
		if err := joinNotifications(ctx); err != nil {
			return err
		}
		if err := fanout.Close(ctx); err != nil {
			return err
		}
		return application.Close()
	}

	so := sse.DefaultOptions()
	so.Authenticate = application.Authenticate
	so.Authorize = application.Authorize
	so.HeartbeatInterval = o.heartbeat
	so.RecheckInterval = o.recheck
	so.MaxConnectionLifetime = o.lifetime
	if o.seed {
		if err = application.Seed(life, os.Getenv("BROADCAST_EXAMPLE_PASSWORD")); err != nil {
			return errors.Join(err, cleanup())
		}
	}

	var tickets *Tickets
	if websocketMode {
		ticketKey, keyErr := base64.StdEncoding.DecodeString(os.Getenv("BROADCAST_EXAMPLE_TICKET_KEY"))
		if keyErr != nil {
			return errors.Join(errors.New("example: invalid ticket key configuration"), cleanup())
		}
		tickets, err = application.NewTickets(ticketKey)
		if err != nil {
			return errors.Join(err, cleanup())
		}
	}
	if pluginMode {
		host, e := app.New(&app.Options{Config: emptyConfig{}, Database: application.DB, DatabaseDialect: "sqlite", Cache: application.Cache, Queue: memoryqueue.New(), Sessions: application.Sessions, Logger: slog.Default()})
		if e != nil {
			return errors.Join(e, cleanup())
		}
		publisher := broadcast.PublisherFunc(func(ctx context.Context, event broadcast.Event) error {
			return app.Resolve[broadcast.Publisher](host).Publish(ctx, event)
		})
		integrationOptions := broadcastplugin.Options{Service: broadcast.Options{Publisher: fanout}, Lifetime: life}
		if !websocketMode || mixedMode {
			integrationOptions.SSE = &so
		}
		if websocketMode {
			options := websocketOptions(application, publisher, o)
			integrationOptions.WebSocket = &options
			integrationOptions.WebSocketMiddleware = []web.Middleware{web.FromMiddleware(tickets.Wrap)}
		}
		integration, e := broadcastplugin.New(integrationOptions)
		if e != nil {
			return errors.Join(e, cleanup())
		}
		if e = host.UsePlugin(integration); e != nil {
			return errors.Join(e, cleanup())
		}
		server := web.New(host, web.WithAddress(o.listen), web.WithDevelopment(true))

		attachRoutes(server, application.Handler(publisher))
		if websocketMode {
			server.API("", func(r *web.Router) { r.Post("/broadcast/ws-ticket", web.FromHTTP(tickets.Handler())) })
		}
		err = server.Run(life)
		cancelLife()
		if errors.Is(err, web.ErrHandlersRunning) {
			return err
		}
		join, cancel := closeContext()
		joinErr := integration.Shutdown(join, nil)
		cancel()
		if joinErr == nil {
			return errors.Join(err, cleanup())
		}
		return errors.Join(err, joinErr)
	}
	service, err := broadcast.NewService(broadcast.Options{Publisher: fanout})
	if err != nil {
		return errors.Join(err, cleanup())
	}

	var gateway interface {
		http.Handler
		Start(context.Context) error
		Close(context.Context) error
	}

	if websocketMode {
		options := websocketOptions(application, service, o)
		gateway, err = ws.New(fanout, options)
	} else {
		gateway, err = sse.New(fanout, so)
	}
	if err != nil {
		return errors.Join(err, cleanup())
	}
	if err = gateway.Start(life); err != nil {
		ctx, cancel := closeContext()
		_ = gateway.Close(ctx)
		cancel()
		return errors.Join(err, cleanup())
	}

	var secondary *sse.Gateway
	if mixedMode {
		secondary, err = sse.New(fanout, so)
		if err == nil {
			err = secondary.Start(life)
		}
		if err != nil {
			cancelLife()
			ctx, cancel := closeContext()
			defer cancel()
			joinErr := gateway.Close(ctx)
			if secondary != nil {
				joinErr = errors.Join(joinErr, secondary.Close(ctx))
			}
			if joinErr != nil {
				return errors.Join(err, joinErr)
			}
			return errors.Join(err, cleanup())
		}
	}
	closeGateways := func(ctx context.Context) error {
		results := make(chan error, 2)
		go func() { results <- gateway.Close(ctx) }()
		n := 1
		if secondary != nil {
			n++
			go func() { results <- secondary.Close(ctx) }()
		}
		var result error
		for range n {
			result = errors.Join(result, <-results)
		}
		return result
	}
	mux := http.NewServeMux()
	if websocketMode {
		mux.Handle("/broadcast/ws", tickets.Wrap(gateway))
		if secondary != nil {
			mux.Handle("/broadcast/events", secondary)
		}
		mux.Handle("/broadcast/ws-ticket", tickets.Handler())
	} else {
		mux.Handle("/broadcast/events", gateway)
	}
	mux.Handle("/", application.Handler(service))
	requests := trackRequests(mux)
	server := &http.Server{Handler: requests, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, MaxHeaderBytes: 8192}
	listener, err := net.Listen("tcp", o.listen)
	if err != nil {
		cancelLife()
		ctx, cancel := closeContext()
		_ = closeGateways(ctx)
		cancel()
		return errors.Join(err, cleanup())
	}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	if err = json.NewEncoder(os.Stdout).Encode(struct {
		Listening string `json:"listening"`
	}{listener.Addr().String()}); err != nil {
		cancelLife()
		_ = server.Close()
	}
	select {
	case <-life.Done():
	case err = <-served:
		served = nil
	}
	cancelLife()
	ctx, stop := closeContext()
	defer stop()
	requests.stop()
	shutdownErr := server.Shutdown(ctx)
	if shutdownErr != nil {
		_ = server.Close()
	}
	if served != nil {
		serveErr := <-served
		if !errors.Is(serveErr, http.ErrServerClosed) {
			err = errors.Join(err, serveErr)
		}
	}
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	handlersErr := requests.join(ctx)
	joinErr := closeGateways(ctx)
	if handlersErr == nil && joinErr == nil {
		return errors.Join(err, shutdownErr, cleanup())
	}
	return errors.Join(err, shutdownErr, handlersErr, joinErr)
}

// RunWorker publishes exactly once through one explicitly selected shared driver.
// It starts no HTTP server/gateway, retries no publication, and logs no credentials.
func RunWorker(ctx context.Context, args []string) (result error) {
	fs := flag.NewFlagSet("broadcast-worker", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	o := commandFlags(fs)
	channel := fs.String("channel", "orders.42", "exact logical channel")
	id := fs.String("id", "", "correlation ID, generated if empty")
	data := fs.String("data", `{"changed":true}`, "JSON event data")
	if err := fs.Parse(args); err != nil {
		return err
	}
	fanout, err := NewBackend(o.backend)
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := closeContext()
		defer cancel()
		result = errors.Join(result, fanout.Close(closeCtx))
	}()
	service, err := broadcast.NewService(broadcast.Options{Publisher: fanout})
	if err != nil {
		return err
	}
	if *id == "" {
		*id = rand.Text()
	}
	if err = service.Publish(ctx, broadcast.Event{ID: *id, Channel: *channel, Name: "state.changed", Data: json.RawMessage(*data)}); err != nil {
		outputErr := json.NewEncoder(os.Stdout).Encode(struct {
			Error string `json:"error"`
		}{publicationFailure(err)})
		return errors.Join(err, outputErr)
	}
	if err = json.NewEncoder(os.Stdout).Encode(struct {
		Published string `json:"published"`
	}{*id}); err != nil {
		return fmt.Errorf("example: worker output: %w", err)
	}
	return nil
}

// publicationFailure exposes a finite classification without backend diagnostics
// or caller-controlled identifiers. Uncertainty takes priority over availability.
func publicationFailure(err error) string {
	switch {
	case errors.Is(err, broadcast.ErrSubmissionUncertain):
		return "submission_uncertain"
	case errors.Is(err, broadcast.ErrRejected):
		return "rejected"
	case errors.Is(err, broadcast.ErrInvalidEvent), errors.Is(err, broadcast.ErrTooLarge):
		return "invalid_event"
	default:
		return "unavailable"
	}
}

func websocketOptions(application *Application, publisher broadcast.Publisher, o *commandOptions) ws.Options {
	options := ws.DefaultOptions()
	options.Authenticate = application.AuthenticateWebSocket
	options.Authorize = application.Authorize
	options.AuthorizeMessage = application.AuthorizeMessage
	options.Handler = application.MessageHandler(publisher)
	options.HeartbeatInterval = o.heartbeat
	options.PongTimeout = min(options.PongTimeout, o.heartbeat)
	options.RecheckInterval = o.recheck
	options.MaxConnectionLifetime = o.lifetime
	return options
}
