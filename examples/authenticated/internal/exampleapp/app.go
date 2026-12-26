package exampleapp

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"path/filepath"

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
	DB       *sql.DB
	Auth     *auth.Service
	Sessions *session.Provider
	Cache    *sqlcache.Cache
	options  Options
	store    *auth.SQLStore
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
	defer func() {
		if err != nil {
			_ = db.Close()
		}
	}()
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(4)
	a := &Application{DB: db, options: o}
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
	a.Cache, err = sqlcache.New(db, sqlcache.SQLite, sqlcache.WithStorageNamespace(o.Namespace+":cache"))
	if err != nil {
		return nil, err
	}
	if err = a.Cache.Migrate(ctx); err != nil {
		return nil, err
	}
	ao := auth.DefaultOptions()
	ao.Keys = map[string][]byte{"example": o.Key}
	ao.ActiveKey = "example"
	ao.Sessions = a.Sessions
	ao.Registration = false
	// This example exposes only pre-seeded login. Delivery is deliberately absent;
	// registration/password-reset endpoints are not mounted by this application.
	ao.Sender = auth.SenderFunc(func(context.Context, auth.Message) error { return auth.ErrForbidden })
	ao.NewRateLimiter = func(namespace string, policy ratelimiter.Policy) (ratelimiter.Limiter, error) {
		limiter, e := sqllimit.New(db, sqllimit.SQLite, policy, o.Namespace+":"+namespace)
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

func (a *Application) schema(ctx context.Context) error {
	tx, err := a.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err = tx.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS broadcast_example_schema (version INTEGER PRIMARY KEY)"); err != nil {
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
		if _, e = tx.ExecContext(ctx, "CREATE TABLE broadcast_example_members (user_id TEXT NOT NULL, channel TEXT NOT NULL, PRIMARY KEY(user_id,channel), FOREIGN KEY(user_id) REFERENCES auth_users(id))"); e != nil {
			return e
		}
		if _, e = tx.ExecContext(ctx, "INSERT INTO broadcast_example_schema(version) VALUES(1)"); e != nil {
			return e
		}
	} else if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS broadcast_example_state (channel TEXT PRIMARY KEY, revision BIGINT NOT NULL)"); err != nil {
		return err
	}
	return tx.Commit()
}

// Options returns a detached snapshot suitable for another local process.
func (a *Application) Options() Options {
	o := a.options
	o.Key = append([]byte(nil), o.Key...)
	return o
}

// Close releases caller-owned SQL state after all borrowers have joined.
func (a *Application) Close() error { return a.DB.Close() }
