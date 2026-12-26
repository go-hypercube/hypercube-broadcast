package exampleapp

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestHTTPShutdownKeepsResourcesUntilHandlersJoin(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	requests := trackRequests(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { close(entered); <-release }))
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		requests.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil))
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("handler did not enter")
	}
	done := requests.stop()
	select {
	case <-done:
		t.Fatal("shutdown released an active handler")
	default:
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := requests.join(ctx); err == nil {
		t.Fatal("uncooperative handler was reported joined")
	}
	close(release)
	<-returned
	if err := requests.join(t.Context()); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	requests.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
	if w.Code != 503 {
		t.Fatal(w.Code)
	}
}
