package exampleapp

import "context"

// websocketSchema is an idempotent, local example migration. Tickets store
// sealed credentials only; chat records are application state, never a command
// inbox, event log or publication retry queue.
func (a *Application) websocketSchema(ctx context.Context) error {
	for _, statement := range []string{
		`CREATE TABLE IF NOT EXISTS broadcast_example_actions (user_id TEXT NOT NULL, channel TEXT NOT NULL, action TEXT NOT NULL, PRIMARY KEY(user_id,channel,action), FOREIGN KEY(user_id) REFERENCES auth_users(id))`,
		`CREATE TABLE IF NOT EXISTS broadcast_example_messages (id TEXT PRIMARY KEY, channel TEXT NOT NULL, sender TEXT NOT NULL, text TEXT NOT NULL, created_at BIGINT NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS broadcast_example_tickets (digest BLOB PRIMARY KEY, namespace TEXT NOT NULL, sealed BLOB NOT NULL, expires BIGINT NOT NULL, subject TEXT NOT NULL, audience TEXT NOT NULL, origin TEXT NOT NULL, channels TEXT NOT NULL)`,
		`CREATE INDEX IF NOT EXISTS broadcast_example_ticket_expiry ON broadcast_example_tickets(namespace,expires)`,
	} {
		if _, err := a.DB.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	return nil
}
