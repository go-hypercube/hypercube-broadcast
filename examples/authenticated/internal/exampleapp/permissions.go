package exampleapp

import (
	"context"
	"database/sql"
	"errors"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/sse"
)

// Authorize reads current application-owned exact-channel membership from SQL.
// An unchanged principal can lose permission immediately on its next check.
func (a *Application) Authorize(ctx context.Context, id sse.Identity, channel string) error {
	var allowed int
	err := a.DB.QueryRowContext(ctx, "SELECT 1 FROM broadcast_example_members WHERE user_id=(SELECT id FROM auth_users WHERE public_id=?) AND channel=?", id.Subject, channel).Scan(&allowed)
	if errors.Is(err, sql.ErrNoRows) {
		return sse.ErrForbidden
	}
	return err
}

// SetPermission changes authoritative membership through bounded server tooling.
func (a *Application) SetPermission(parent context.Context, subject, channel string, allow bool) error {
	if _, err := broadcast.ChannelTopic(a.options.Namespace, channel); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, a.options.Timeout)
	defer cancel()
	query := "DELETE FROM broadcast_example_members WHERE user_id=(SELECT id FROM auth_users WHERE public_id=?) AND channel=?"
	if allow {
		query = "INSERT OR IGNORE INTO broadcast_example_members(user_id,channel) VALUES((SELECT id FROM auth_users WHERE public_id=?),?)"
	}
	_, err := a.DB.ExecContext(ctx, query, subject, channel)
	return err
}
