package exampleapp

import "context"

// websocketSchema is an idempotent, local example migration. Tickets store
// sealed credentials only; chat records are application state, never a command
// inbox, event log or publication retry queue.
func (a *Application) websocketSchema(ctx context.Context) error {
	for _, statement := range []string{
		`CREATE TABLE IF NOT EXISTS broadcast_example_actions (id INTEGER PRIMARY KEY AUTOINCREMENT, user_id BIGINT NOT NULL, channel TEXT NOT NULL, action TEXT NOT NULL, UNIQUE(user_id,channel,action), FOREIGN KEY(user_id) REFERENCES auth_users(id))`,
		`CREATE TABLE IF NOT EXISTS broadcast_example_messages (id INTEGER PRIMARY KEY AUTOINCREMENT, public_id TEXT NOT NULL UNIQUE, channel TEXT NOT NULL, sender BIGINT NOT NULL REFERENCES auth_users(id), text TEXT NOT NULL, created_at BIGINT NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS broadcast_example_tickets (id INTEGER PRIMARY KEY AUTOINCREMENT, digest BLOB NOT NULL UNIQUE, namespace TEXT NOT NULL, sealed BLOB NOT NULL, expires BIGINT NOT NULL, user_id BIGINT NOT NULL REFERENCES auth_users(id), audience TEXT NOT NULL, origin TEXT NOT NULL, channels TEXT NOT NULL)`,
		`CREATE INDEX IF NOT EXISTS broadcast_example_ticket_expiry ON broadcast_example_tickets(namespace,expires)`,
	} {
		if _, err := a.DB.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	return nil
}
