package exampleapp

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"path/filepath"
	"sync"

	"github.com/go-hypercube/go-hypercube/app"
	notification "github.com/go-hypercube/hypercube-notification"

	"github.com/go-hypercube/go-hypercube/database"
	"github.com/go-hypercube/go-hypercube/ratelimiter"
	"github.com/go-hypercube/go-hypercube/session"
	auth "github.com/go-hypercube/hypercube-auth"
	sqlcache "github.com/go-hypercube/hypercube-cache-sql"
	sqllimit "github.com/go-hypercube/hypercube-ratelimiter-sql"
	_ "github.com/mattn/go-sqlite3"
)

// Application owns DB. Auth, Sessions and Cache borrow it until every gateway,
// HTTP handler and publisher is joined; Close must be called last by the caller.
type Application struct {
	// DB owns the shared SQL pool; all other services borrow it.
	DB *sql.DB
	// Auth supplies configured email authentication.
	Auth *auth.Service
	// Sessions stores authoritative shared sessions.
	Sessions *session.Provider
	// Cache supplies shared SQL cache state.
	Cache *sqlcache.Cache
	// options contains detached application configuration.
	options Options
	// store supplies authoritative authentication transactions.
	store *auth.SQLStore
	// notificationHost owns dispatch, job registration, and notification observations.
	notificationHost *app.App
	// notifications prepares auth delivery snapshots.
	notifications *notification.Service
	// notificationQueues contains distinct registered job queues.
	notificationQueues []string
	// notificationMu protects runner ownership and shutdown admission.
	notificationMu sync.Mutex
	// notificationCancel stops the active runner, if any.
	notificationCancel context.CancelFunc
	// notificationDone closes only after all notification workers join.
	notificationDone chan struct{}
	// closing prevents new runners during and after shutdown.
	closing bool
}

// Open opens shared SQLite/WAL state and bounded schema initialization. It starts
// no background worker and never seeds or changes existing application grants.
func Open(parent context.Context, o Options) (result *Application, err error) {
	o, err = normalize(o)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(parent, 2*o.Timeout)
	defer cancel()
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	path, err := filepath.Abs(o.DatabasePath)
	if err != nil {
		return nil, err
	}
	uri := url.URL{Scheme: "file", Path: path}
	dsn := uri.String() + "?_foreign_keys=on&_journal_mode=WAL&_busy_timeout=5000&_txlock=immediate"
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(4)
	a := &Application{DB: db, options: o}
	defer func() {
		if err != nil {
			err = errors.Join(err, a.Close())
		}
	}()
	if err = db.PingContext(ctx); err != nil {
		return nil, err
	}
	if err = a.schema(ctx); err != nil {
		return nil, err
	}
	if err = a.websocketSchema(ctx); err != nil {
		return nil, err
	}
	a.store, err = auth.NewSQLStore(db, database.SQLite)
	if err != nil {
		return nil, err
	}
	sessionStore, err := session.NewSQLStore(db, database.SQLite)
	if err != nil {
		return nil, err
	}
	if err = sessionStore.EnsureSchema(ctx); err != nil {
		return nil, err
	}
	a.Sessions, err = session.New(session.Options{Store: sessionStore, Namespace: o.Namespace + ":session:", Timeout: o.Timeout})
	if err != nil {
		return nil, err
	}
	a.Cache, err = sqlcache.New(db, database.SQLite, sqlcache.WithStorageNamespace(o.Namespace+":cache"))
	if err != nil {
		return nil, err
	}
	if err = a.Cache.Migrate(ctx); err != nil {
		return nil, err
	}
	if err = a.openNotifications(ctx); err != nil {
		return nil, err
	}
	ao := auth.DefaultOptions()
	ao.EncryptionKeys, err = o.Keys.Derive("auth-encryption")
	if err != nil {
		return nil, err
	}
	ao.ProofKeys, err = o.Keys.Derive("auth-proof")
	if err != nil {
		return nil, err
	}
	ao.Sessions = a.Sessions
	ao.Registration = false
	ao.Notifications = a.notifications
	ao.NewRateLimiter = func(namespace string, policy ratelimiter.Policy) (ratelimiter.Limiter, error) {
		limiter, e := sqllimit.New(db, database.SQLite, policy, o.Namespace+":"+namespace)
		if e != nil {
			return nil, e
		}
		if e = limiter.Migrate(ctx); e != nil {
			return nil, e
		}
		return limiter, nil
	}
	a.Auth, err = auth.NewService(ao, a.store)
	if err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	return a, nil
}

// schema initializes application records within the bounded startup context.
func (a *Application) schema(ctx context.Context) error {
	tx, err := a.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err = tx.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS broadcast_example_schema (id INTEGER PRIMARY KEY AUTOINCREMENT, version INTEGER NOT NULL UNIQUE)"); err != nil {
		return err
	}
	var version int
	err = tx.QueryRowContext(ctx, "SELECT version FROM broadcast_example_schema WHERE version=1").Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		migrations, e := auth.Migrations(database.SQLite)
		if e != nil {
			return e
		}
		for _, m := range migrations {
			for _, statement := range m.Up {
				if _, e = tx.ExecContext(ctx, statement); e != nil {
					return e
				}
			}
		}
		if _, e = tx.ExecContext(ctx, "CREATE TABLE broadcast_example_members (id INTEGER PRIMARY KEY AUTOINCREMENT, user_id BIGINT NOT NULL, channel TEXT NOT NULL, UNIQUE(user_id,channel), FOREIGN KEY(user_id) REFERENCES auth_users(id))"); e != nil {
			return e
		}
		if _, e = tx.ExecContext(ctx, "INSERT INTO broadcast_example_schema(version) VALUES(1)"); e != nil {
			return e
		}
	} else if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS broadcast_example_state (id INTEGER PRIMARY KEY AUTOINCREMENT, channel TEXT NOT NULL UNIQUE, revision BIGINT NOT NULL)"); err != nil {
		return err
	}
	return tx.Commit()
}

// Options returns a detached snapshot suitable for another local process.
func (a *Application) Options() Options {
	return cloneOptions(a.options)
}

// Close cancels and joins notification workers, shuts down their host, then
// closes SQL state. Other borrowers must already be joined by the caller.
// A join or host shutdown failure leaves resources open for active borrowers.
func (a *Application) Close() error {
	a.notificationMu.Lock()
	a.closing = true
	cancel, done := a.notificationCancel, a.notificationDone
	a.notificationMu.Unlock()
	ctx, stop := closeContext()
	defer stop()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if a.notificationHost != nil {
		if err := a.notificationHost.Shutdown(ctx); err != nil {
			return err
		}
	}
	return a.DB.Close()
}
