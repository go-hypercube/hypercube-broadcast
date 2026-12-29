package exampleapp

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
	"unicode/utf8"

	auth "github.com/go-hypercube/hypercube-auth"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
	ws "github.com/go-hypercube/hypercube-broadcast/websocket"
)

type chatInput struct {
	RoomID string `json:"roomId"`
	Text   string `json:"text"`
}

func parseChat(r ws.Request) (chatInput, string, error) {
	var in chatInput
	if !utf8.Valid(r.Data) || json.Unmarshal(r.Data, &in) != nil || len(in.RoomID) == 0 || len(in.RoomID) > 64 {
		return in, "", &ws.ClientError{Code: "invalid_message", Message: "Choose a room and text"}
	}
	channel := "room." + in.RoomID
	if _, err := broadcast.ChannelTopic("validation", channel); err != nil {
		return in, "", &ws.ClientError{Code: "invalid_room", Message: "Choose a room"}
	}
	return in, channel, nil
}

func trustedChatSubject(id ws.Identity) bool {
	p, ok := id.Value.(auth.Principal)
	return ok && id.Subject != "" && p.UserID == id.Subject
}

// SetActionPermission is bounded, application-owned tooling, independent of the
// channel subscription ACL. It grants only the example chat.send action.
func (a *Application) SetActionPermission(parent context.Context, subject, channel string, allow bool) error {
	if _, err := broadcast.ChannelTopic("validation", channel); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, a.options.Timeout)
	defer cancel()
	query := "DELETE FROM broadcast_example_actions WHERE user_id=(SELECT id FROM auth_users WHERE public_id=?) AND channel=? AND action='chat.send'"
	if allow {
		query = "INSERT OR IGNORE INTO broadcast_example_actions(user_id,channel,action) VALUES((SELECT id FROM auth_users WHERE public_id=?),?,'chat.send')"
	}
	_, err := a.DB.ExecContext(ctx, query, subject, channel)
	return err
}

// AuthorizeMessage validates a fresh principal and current action permission.
// Unknown actions are routed to the handler for a safe unknown_action rejection.
func (a *Application) AuthorizeMessage(ctx context.Context, id ws.Identity, r ws.Request) error {
	if !trustedChatSubject(id) {
		return ws.ErrForbidden
	}
	if r.Action != "chat.send" {
		return nil
	}
	_, channel, err := parseChat(r)
	if err != nil {
		return ws.ErrForbidden
	}
	var found int
	err = a.DB.QueryRowContext(ctx, "SELECT 1 FROM broadcast_example_actions WHERE user_id=(SELECT id FROM auth_users WHERE public_id=?) AND channel=? AND action='chat.send'", id.Subject, channel).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return ws.ErrForbidden
	}
	return err
}

// MessageHandler commits normal application state, then publishes exactly once.
// A publication failure after commit is an UNKNOWN outcome, never a rejection.
// The sample deliberately has no outbox or atomic database/fanout transaction.
func (a *Application) MessageHandler(publisher broadcast.Publisher) ws.MessageHandler {
	return ws.MessageHandlerFunc(func(ctx context.Context, id ws.Identity, r ws.Request) (json.RawMessage, error) {
		if r.Action != "chat.send" {
			return nil, ws.ErrUnknownAction
		}
		if !trustedChatSubject(id) {
			return nil, &ws.ClientError{Code: "forbidden", Message: "Action is forbidden"}
		}
		input, channel, err := parseChat(r)
		if err != nil {
			return nil, err
		}
		if !utf8.ValidString(input.Text) || len(input.Text) == 0 || len(input.Text) > 1000 {
			return nil, &ws.ClientError{Code: "invalid_text", Message: "Use 1 to 1000 bytes of text"}
		}
		tx, err := a.DB.BeginTx(ctx, nil)
		if err != nil {
			return nil, err
		}
		defer func() { _ = tx.Rollback() }()
		// Permission and state invariants can change after the callback. Recheck in
		// the same application transaction that performs the state mutation.
		var found int
		err = tx.QueryRowContext(ctx, "SELECT 1 FROM broadcast_example_actions WHERE user_id=(SELECT id FROM auth_users WHERE public_id=?) AND channel=? AND action='chat.send'", id.Subject, channel).Scan(&found)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, &ws.ClientError{Code: "forbidden", Message: "Action is forbidden"}
		}
		if err != nil {
			return nil, err
		}
		messageID := rand.Text()
		if _, err = tx.ExecContext(ctx, "INSERT INTO broadcast_example_messages(public_id,channel,sender,text,created_at) VALUES(?,?,(SELECT id FROM auth_users WHERE public_id=?),?,?)", messageID, channel, id.Subject, input.Text, time.Now().UnixMilli()); err != nil {
			return nil, err
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO broadcast_example_state(channel,revision) VALUES(?,1) ON CONFLICT(channel) DO UPDATE SET revision=revision+1", channel); err != nil {
			return nil, err
		}
		if err = tx.Commit(); err != nil {
			return nil, err
		}
		payload, _ := json.Marshal(struct {
			MessageID string `json:"messageId"`
			Sender    string `json:"sender"`
		}{messageID, id.Subject})
		if publisher == nil {
			return nil, errors.New("example: publication unavailable after commit")
		}
		if err = publisher.Publish(ctx, broadcast.Event{Channel: channel, Name: "chat.created", Data: payload}); err != nil {
			return nil, errors.New("example: publication outcome unknown after commit")
		}
		return json.Marshal(struct {
			MessageID string `json:"messageId"`
		}{messageID})
	})
}
