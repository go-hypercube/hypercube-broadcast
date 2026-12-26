package integration

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/examples/authenticated/internal/exampleapp"
)

func TestExampleStateMutationPublishesOnce(t *testing.T) {
	a := authApp(t)
	r := credential(t, a, false)
	var calls atomic.Int32
	service, err := broadcast.NewService(broadcast.Options{Publisher: broadcast.PublisherFunc(func(_ context.Context, event broadcast.Event) error {
		calls.Add(1)
		if event.ID == "" || event.Time.IsZero() {
			t.Error("HTTP handler bypassed validating service")
		}
		return nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	handler := a.Handler(service)
	request := httptest.NewRequest("POST", "http://example.test/demo/publish", strings.NewReader(`{"channel":"orders.42"}`))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Cookie", r.Header.Get("Cookie"))
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, request)
	if w.Code != 204 || calls.Load() != 1 {
		t.Fatalf("code=%d calls=%d", w.Code, calls.Load())
	}
	request = httptest.NewRequest("GET", "http://example.test/demo/state?channel=orders.42", nil)
	request.Header.Set("Cookie", r.Header.Get("Cookie"))
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, request)
	var state struct{ Revision int }
	if err = json.Unmarshal(w.Body.Bytes(), &state); err != nil || w.Code != 200 || state.Revision != 1 {
		t.Fatalf("state code=%d revision=%d err=%v", w.Code, state.Revision, err)
	}
}

func TestExampleLoginRejectsCrossOriginAndCredentialQuery(t *testing.T) {
	a := authApp(t)
	handler := a.Handler(nil)
	r := httptest.NewRequest("POST", "http://example.test/demo/login", strings.NewReader(`{"Email":"alice@example.test","Password":"correct-example-password"}`))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Origin", "http://evil.test")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if w.Code != 403 {
		t.Fatal(w.Code)
	}
	r = httptest.NewRequest("GET", "http://example.test/demo/state?channel=orders.42&user="+exampleapp.AliceID+"&token=forged", nil)
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if w.Code != 401 {
		t.Fatal(w.Code)
	}
}
