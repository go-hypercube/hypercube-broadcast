package websocket

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sdk "github.com/coder/websocket"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/internal/testkit"
)

func subscriptionPeer(t *testing.T, f *testkit.Fanout, o Options, query string) (*Gateway, *sdk.Conn) {
	t.Helper()
	g := running(t, f, o)
	s := httptest.NewServer(g)
	t.Cleanup(s.Close)
	c := connect(t, s.URL+query, nil)
	frame(t, c)
	return g, c
}

func TestSubscribeAllOrNothing(t *testing.T) {
	o := policies()
	o.Authorize = func(_ context.Context, _ Identity, ch string) error {
		if ch == "denied" {
			return ErrForbidden
		}
		return nil
	}
	f := testkit.NewFanout()
	_, c := subscriptionPeer(t, f, o, "?channel=room.1")
	n := len(f.History())
	send(t, c, `{"type":"subscribe","id":"1","channels":["room.2","denied"]}`)
	got := frame(t, c)
	if !strings.Contains(string(got["error"]), `"code":"forbidden"`) || len(f.History()) != n {
		t.Fatal(got, f.History())
	}
	send(t, c, `{"type":"subscribe","id":"2","channels":["room.2"]}`)
	got = frame(t, c)
	if string(got["channels"]) != `["room.1","room.2"]` {
		t.Fatal(got)
	}
}

func TestSubscribeExistingTopicStillAuthorizes(t *testing.T) {
	var deny atomic.Bool
	o := policies()
	o.Authorize = func(context.Context, Identity, string) error {
		if deny.Load() {
			return ErrForbidden
		}
		return nil
	}
	f := testkit.NewFanout()
	_, c := subscriptionPeer(t, f, o, "?channel=room.1")
	deny.Store(true)
	send(t, c, `{"type":"subscribe","id":"1","channels":["room.1"]}`)
	if !strings.Contains(string(frame(t, c)["error"]), `"code":"forbidden"`) {
		t.Fatal("cached authorization")
	}
}

func TestDynamicConnectionChannelLimit(t *testing.T) {
	o := policies()
	o.MaxChannelsPerConnection = 1
	_, c := subscriptionPeer(t, testkit.NewFanout(), o, "?channel=room.1")
	send(t, c, `{"type":"subscribe","id":"1","channels":["room.2"]}`)
	if !strings.Contains(string(frame(t, c)["error"]), `"code":"capacity"`) {
		t.Fatal("channel limit not enforced")
	}
	send(t, c, `{"type":"unsubscribe","id":"2","channels":["room.1"]}`)
	if string(frame(t, c)["channels"]) != `[]` {
		t.Fatal("failed addition changed membership")
	}
}

func TestSubscribeReplyPrecedesNewEvents(t *testing.T) {
	f := testkit.NewFanout()
	f.BeforeChange = func(ctx context.Context, ch testkit.Change) error {
		if ch.Kind == "subscribe" && len(ch.Channels) > 0 && ch.Channels[0] == "room.2" {
			return f.Latest().Emit(ctx, wireEvent("room.2"))
		}
		return nil
	}
	_, c := subscriptionPeer(t, f, policies(), "?channel=room.1")
	send(t, c, `{"type":"subscribe","id":"1","channels":["room.2"]}`)
	if string(frame(t, c)["type"]) != `"subscribed"` {
		t.Fatal("early event preceded ack")
	}
	if string(frame(t, c)["type"]) != `"broadcast"` {
		t.Fatal("early event lost")
	}
}

func TestNoRemovedEventsAfterUnsubscribeReply(t *testing.T) {
	f := testkit.NewFanout()
	_, c := subscriptionPeer(t, f, policies(), "?channel=room.1")
	send(t, c, `{"type":"unsubscribe","id":"1","channels":["room.1"]}`)
	if string(frame(t, c)["type"]) != `"unsubscribed"` {
		t.Fatal("missing ack")
	}
	if err := f.Latest().Emit(t.Context(), wireEvent("room.1")); err != nil {
		t.Fatal(err)
	}
	send(t, c, `{"type":"request","id":"2","action":"a","data":null}`)
	got := frame(t, c)
	if string(got["type"]) != `"error"` {
		t.Fatal("removed event after ack", got)
	}
}

func TestOverlappingClientsReferenceCounts(t *testing.T) {
	f := testkit.NewFanout()
	g := running(t, f, policies())
	s := httptest.NewServer(g)
	defer s.Close()
	a, b := connect(t, s.URL+"?channel=room.1", nil), connect(t, s.URL+"?channel=room.1", nil)
	frame(t, a)
	frame(t, b)
	n := len(f.History())
	send(t, a, `{"type":"unsubscribe","id":"1","channels":["room.1"]}`)
	frame(t, a)
	if len(f.History()) != n {
		t.Fatal("removed still-used physical topic")
	}
	send(t, b, `{"type":"unsubscribe","id":"1","channels":["room.1"]}`)
	frame(t, b)
	history := f.History()
	if len(history) != n+1 || history[len(history)-1].Kind != "unsubscribe" {
		t.Fatal(history)
	}
}

func TestPartialSubscribeFailureResetsGateway(t *testing.T) {
	f := testkit.NewFanout()
	f.BeforeChange = func(_ context.Context, ch testkit.Change) error {
		if ch.Kind == "subscribe" && len(ch.Channels) > 0 && ch.Channels[0] == "room.2" {
			return broadcast.ErrUnavailable
		}
		return nil
	}
	o := policies()
	o.ReconnectMinDelay = time.Second
	g, c := subscriptionPeer(t, f, o, "?channel=room.1")
	send(t, c, `{"type":"subscribe","id":"1","channels":["room.2","room.3"]}`)
	got := frame(t, c)
	if string(got["type"]) != `"stream.reset"` {
		t.Fatal(got)
	}
	if g.Health().State != HealthReconnecting {
		t.Fatal(g.Health())
	}
}

func TestCanceledUnsubscribeInvalidatesSession(t *testing.T) {
	f := testkit.NewFanout()
	f.BeforeChange = func(ctx context.Context, ch testkit.Change) error {
		if ch.Kind == "unsubscribe" {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}
	o := policies()
	o.CallbackTimeout = 20 * time.Millisecond
	o.ReconnectMinDelay = time.Second
	_, c := subscriptionPeer(t, f, o, "?channel=room.1")
	send(t, c, `{"type":"unsubscribe","id":"1","channels":["room.1"]}`)
	if string(frame(t, c)["type"]) != `"stream.reset"` {
		t.Fatal("uncertain removal not fenced")
	}
}

func TestDynamicSubjectChangeEndsStream(t *testing.T) {
	var changed atomic.Bool
	o := policies()
	o.Authenticate = func(context.Context, *http.Request) (Identity, error) {
		subject := "user"
		if changed.Load() {
			subject = "other"
		}
		return Identity{Subject: subject}, nil
	}
	_, c := subscriptionPeer(t, testkit.NewFanout(), o, "")
	changed.Store(true)
	send(t, c, `{"type":"subscribe","id":"1","channels":["room.1"]}`)
	got := frame(t, c)
	if string(got["type"]) != `"stream.end"` || string(got["reason"]) != `"identity_changed"` {
		t.Fatal(got)
	}
}

func TestPeriodicRecheckIncludesAddedChannels(t *testing.T) {
	var revoked atomic.Bool
	o := policies()
	o.Reauthorization = ReauthorizePeriodic
	o.RecheckInterval = 10 * time.Millisecond
	o.Authorize = func(_ context.Context, _ Identity, ch string) error {
		if ch == "room.2" && revoked.Load() {
			return ErrForbidden
		}
		return nil
	}
	_, c := subscriptionPeer(t, testkit.NewFanout(), o, "?channel=room.1")
	send(t, c, `{"type":"subscribe","id":"1","channels":["room.2"]}`)
	frame(t, c)
	revoked.Store(true)
	got := frame(t, c)
	if string(got["reason"]) != `"forbidden"` {
		t.Fatal(got)
	}
}
