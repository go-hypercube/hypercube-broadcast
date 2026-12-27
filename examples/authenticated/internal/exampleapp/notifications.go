package exampleapp

import (
	"context"
	"errors"
	"log/slog"
	"sync"

	"github.com/go-hypercube/go-hypercube/app"
	"github.com/go-hypercube/go-hypercube/config"
	"github.com/go-hypercube/go-hypercube/database"
	"github.com/go-hypercube/go-hypercube/job"
	"github.com/go-hypercube/go-hypercube/job/payload"
	mail "github.com/go-hypercube/hypercube-mail"
	notification "github.com/go-hypercube/hypercube-notification"
	sqlqueue "github.com/go-hypercube/hypercube-queue-sql"
)

// ErrNotificationsStopped identifies an unexpected notification worker exit.
var ErrNotificationsStopped = errors.New("example: notification worker stopped")

// ErrNotificationsRunning prevents concurrent runners from sharing lifecycle ownership.
var ErrNotificationsRunning = errors.New("example: notification workers already running")

// ErrApplicationClosing rejects new workers once application shutdown begins.
var ErrApplicationClosing = errors.New("example: application is closing")

// openNotifications installs encrypted persistent jobs without starting consumers.
func (a *Application) openNotifications(ctx context.Context) error {
	q, err := sqlqueue.New(a.DB, sqlqueue.SQLite, sqlqueue.WithStorageNamespace(a.options.Namespace+":notifications"))
	if err != nil {
		return err
	}
	if err = q.Migrate(ctx); err != nil {
		return err
	}
	a.notificationHost, err = app.New(&app.Options{
		Config: emptyConfig{}, Database: a.DB, DatabaseDialect: database.SQLite,
		Cache: a.Cache, Queue: q, Sessions: a.Sessions, Logger: slog.Default(),
		JobPayloadEncryption: a.options.JobPayloadEncryption,
	})
	if err != nil {
		return err
	}
	options := a.options.Notifications
	options.Dispatcher = a.notificationHost
	if options.Translator == nil {
		options.Translator = a.notificationHost.Translator()
	}
	if options.Events == nil {
		options.Events = a.notificationHost.Events()
	}
	a.notifications, err = notification.NewService(options)
	if err != nil {
		return err
	}
	jobs := a.notifications.Jobs()
	if err = a.notificationHost.RegisterJob(jobs...); err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, j := range jobs {
		if !seen[job.QueueNameFor(j)] {
			seen[job.QueueNameFor(j)] = true
			a.notificationQueues = append(a.notificationQueues, job.QueueNameFor(j))
		}
	}
	return a.notifications.ValidateQueue(notification.ChannelMail)
}

// RunNotifications runs one worker per distinct registered queue until cancellation.
// It joins every worker before returning. The caller owns cancellation and must
// join this call before releasing application resources; Close also cancels it.
func (a *Application) RunNotifications(ctx context.Context) error {
	a.notificationMu.Lock()
	if a.closing {
		a.notificationMu.Unlock()
		return ErrApplicationClosing
	}
	if a.notificationDone != nil {
		a.notificationMu.Unlock()
		return ErrNotificationsRunning
	}
	life, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	a.notificationCancel, a.notificationDone = cancel, done
	a.notificationMu.Unlock()
	defer func() {
		cancel()
		a.notificationMu.Lock()
		close(done)
		a.notificationCancel, a.notificationDone = nil, nil
		a.notificationMu.Unlock()
	}()
	results := make(chan error, len(a.notificationQueues))
	var workers sync.WaitGroup
	for _, name := range a.notificationQueues {
		workers.Go(func() {
			err := a.notificationHost.Worker(life, app.WorkerOptions{QueueName: name})
			if life.Err() == nil {
				err = errors.Join(ErrNotificationsStopped, err)
			}
			results <- err
			cancel()
		})
	}
	workers.Wait()
	close(results)
	var result error
	for err := range results {
		result = errors.Join(result, err)
	}
	return result
}

// notificationConfig loads the email channel, explicit queue settings, and an
// independent job keyring for server commands. It performs no network I/O.
func notificationConfig(cfg config.Config) (notification.Options, *payload.Protector, error) {
	options, err := notification.OptionsFromConfig(cfg, notification.DefaultOptions())
	if err != nil {
		return options, nil, err
	}
	shared, err := mail.OptionsFromConfig(cfg)
	if err != nil {
		return options, nil, err
	}
	service, err := mail.NewService(shared)
	if err != nil {
		return options, nil, err
	}
	channel, err := notification.NewMailChannel(notification.MailChannelOptions{Transport: service, Renderer: shared.Renderer, From: shared.From})
	if err != nil {
		return options, nil, err
	}
	options.Channels = append(options.Channels, channel)
	protector, err := payload.FromConfig(cfg)
	return options, protector, err
}
