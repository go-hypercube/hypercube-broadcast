package exampleapp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"time"

	auth "github.com/go-hypercube/hypercube-auth"
)

const (
	AliceID = "10000000-0000-4000-8000-000000000001"
	BobID   = "20000000-0000-4000-8000-000000000002"
)

// Seed provisions two explicit demo accounts and SQL ACLs. It does not log or
// return passwords/tokens, overwrite accounts, or replace normal auth login.
func (a *Application) Seed(parent context.Context, password string) error {
	if len(password) < 12 || len(password) > 1024 {
		return auth.ErrInvalidInput
	}
	ctx, cancel := context.WithTimeout(parent, 2*a.options.Timeout)
	defer cancel()
	for _, user := range []struct{ id, email, channel string }{{AliceID, "alice@example.test", "orders.42"}, {BobID, "bob@example.test", "account.bob"}} {
		var missing bool
		if err := a.store.Transact(ctx, func(r auth.Repository) error {
			_, err := r.GetUser(user.id)
			if errors.Is(err, auth.ErrNotFound) {
				missing = true
				return nil
			}
			return err
		}); err != nil {
			return err
		}
		if !missing {
			continue
		}
		hash, err := (auth.Argon2id{}).Hash(ctx, password)
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		// Repository seeding uses the auth module's current normalized email lookup
		// format. Ordinary applications should provision users through auth APIs.
		sum := sha256.Sum256([]byte("email:" + user.email))
		identifier := hex.EncodeToString(sum[:])
		if err = a.store.Transact(ctx, func(r auth.Repository) error {
			if _, e := r.GetUser(user.id); e == nil {
				return nil
			} else if !errors.Is(e, auth.ErrNotFound) {
				return e
			}
			if e := r.SaveUser(auth.User{ID: user.id, CreatedAt: now, UpdatedAt: now}); e != nil {
				return e
			}
			if e := r.SaveIdentifier(auth.Identifier{ID: identifier, UserID: user.id, Kind: auth.Email, Value: user.email, VerifiedAt: &now}); e != nil {
				return e
			}
			return r.SavePassword(auth.Password{ID: user.id, Hash: hash, UpdatedAt: now})
		}); err != nil {
			return err
		}
		if err = a.SetPermission(ctx, user.id, user.channel, true); err != nil {
			return err
		}
		room := "room.7"
		if user.id == BobID {
			room = "room.8"
		}
		if err = a.SetPermission(ctx, user.id, room, true); err != nil {
			return err
		}
		if err = a.SetActionPermission(ctx, user.id, room, true); err != nil {
			return err
		}
	}
	return nil
}
