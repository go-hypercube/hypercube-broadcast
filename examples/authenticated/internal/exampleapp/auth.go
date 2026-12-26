package exampleapp

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/go-hypercube/go-hypercube/session"
	auth "github.com/go-hypercube/hypercube-auth"
	"github.com/go-hypercube/hypercube-broadcast/sse"
)

// Authenticate reloads cookie session/token and authoritative auth grant on EVERY
// invocation. Middleware principals and query parameters provide no authority.
func (a *Application) Authenticate(ctx context.Context, r *http.Request) (sse.Identity, error) {
	var principal auth.Principal
	var err error
	headers := r.Header.Values("Authorization")
	if len(headers) > 0 {
		if len(headers) != 1 {
			return sse.Identity{}, sse.ErrUnauthenticated
		}
		parts := strings.Fields(headers[0])
		if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
			return sse.Identity{}, sse.ErrUnauthenticated
		}
		principal, err = a.Auth.AuthenticateToken(ctx, parts[1])
	} else {
		var cookie *http.Cookie
		for _, c := range r.Cookies() {
			if c.Name == a.options.CookieName {
				if cookie != nil {
					return sse.Identity{}, sse.ErrUnauthenticated
				}
				cookie = c
			}
		}
		if cookie == nil {
			return sse.Identity{}, sse.ErrUnauthenticated
		}
		current, e := a.Sessions.Load(ctx, cookie.Value)
		if e != nil {
			if errors.Is(e, session.ErrNotFound) || errors.Is(e, session.ErrInvalidToken) || errors.Is(e, session.ErrInvalidated) {
				return sse.Identity{}, sse.ErrUnauthenticated
			}
			return sse.Identity{}, e
		}
		grant, ok := current.Get("auth.grant")
		if !ok || grant == "" {
			return sse.Identity{}, sse.ErrUnauthenticated
		}
		principal, err = a.Auth.AuthenticateSession(ctx, grant)
	}
	if err != nil {
		switch {
		case errors.Is(err, auth.ErrUnauthenticated), errors.Is(err, auth.ErrInvalidCredentials), errors.Is(err, auth.ErrNotFound):
			return sse.Identity{}, sse.ErrUnauthenticated
		case errors.Is(err, auth.ErrForbidden):
			return sse.Identity{}, sse.ErrForbidden
		default:
			return sse.Identity{}, err
		}
	}
	return sse.Identity{Subject: principal.UserID, Value: principal}, nil
}

// LoginResult contains only the credential selected by the explicit login guard.
type LoginResult struct {
	Principal auth.Principal
	Cookie    *http.Cookie
	Tokens    *auth.TokenPair
}

// Login calls the established auth service; callers supply credentials in a
// finite POST body, never a stream URL. Browser cookies remain HttpOnly.
func (a *Application) Login(parent context.Context, email, password string, bearer bool, ip string) (LoginResult, error) {
	ctx, cancel := context.WithTimeout(parent, a.options.Timeout)
	defer cancel()
	guard := auth.SessionGuard
	if bearer {
		guard = auth.BearerGuard
	}
	result, err := a.Auth.Login(ctx, auth.Email, email, password, auth.LoginOptions{Guard: guard, IP: ip})
	if err != nil {
		return LoginResult{}, err
	}
	if result.Principal == nil {
		return LoginResult{}, auth.ErrUnauthenticated
	}
	out := LoginResult{Principal: *result.Principal, Tokens: result.Tokens}
	if !bearer {
		current, e := a.Sessions.Create(ctx)
		if e != nil {
			return out, e
		}
		current.Put("auth.grant", result.Principal.SessionID)
		token, e := current.Save(ctx)
		if e != nil {
			return out, e
		}
		out.Cookie = &http.Cookie{Name: a.options.CookieName, Value: token, Path: "/", HttpOnly: true, SameSite: http.SameSiteLaxMode}
	}
	return out, nil
}

// Revoke uses the existing auth service's authoritative grant revocation.
func (a *Application) Revoke(ctx context.Context, id sse.Identity) error {
	p, ok := id.Value.(auth.Principal)
	if !ok || id.Subject != p.UserID {
		return sse.ErrUnauthenticated
	}
	return a.Auth.Logout(ctx, p)
}
