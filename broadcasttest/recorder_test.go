package broadcasttest

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// fixture is a completed, independently checkable event.
func fixture() broadcast.Event {
	return broadcast.Event{ID: "id-1", Channel: "room:1", Name: "changed", Time: time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC), Data: json.RawMessage(`{"x":1}`)}
}

func TestRecorderSnapshots(t *testing.T) {
	var r Recorder
	e := fixture()
	if err := r.Publish(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	e.Data[5] = '2'
	events := r.Events()
	if len(events) != 1 || string(events[0].Data) != `{"x":1}` {
		t.Fatal("input aliased or event lost")
	}
	events[0].Data[5] = '3'
	events[0].ID = "changed"
	if got := r.Events(); len(got) != 1 || string(got[0].Data) != `{"x":1}` || got[0].ID != "id-1" {
		t.Fatal("output snapshot aliased")
	}
	r.Reset()
	if len(r.Events()) != 0 {
		t.Fatal("reset retained events")
	}
	if string(events[0].Data) != `{"x":3}` {
		t.Fatal("reset mutated caller snapshot")
	}
}

func TestRecorderConcurrentPublishAndReset(t *testing.T) {
	r := NewRecorder()
	var wg sync.WaitGroup
	for range 30 {
		wg.Go(func() {
			if err := r.Publish(t.Context(), fixture()); err != nil {
				t.Error(err)
			}
			_ = r.Events()
		})
		wg.Go(r.Reset)
	}
	wg.Wait()
	r.Reset()
	if err := r.Publish(t.Context(), fixture()); err != nil {
		t.Fatal(err)
	}
	if len(r.Events()) != 1 {
		t.Fatal("recorder unusable after concurrent reset")
	}
}

func TestRecorderCompletedEvents(t *testing.T) {
	r := NewRecorder()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := r.Publish(ctx, fixture()); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for _, bad := range []broadcast.Event{{}, {ID: "x", Channel: "a", Name: "b", Time: time.Now()}} {
		if err := r.Publish(t.Context(), bad); !errors.Is(err, broadcast.ErrInvalidEvent) {
			t.Fatal(err)
		}
	}
	if len(r.Events()) != 0 {
		t.Fatal("invalid/canceled input recorded")
	}
	s, err := broadcast.NewService(broadcast.Options{Publisher: r})
	if err != nil {
		t.Fatal(err)
	}
	e := fixture()
	e.ID = ""
	e.Time = time.Time{}
	if err = s.Publish(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	events := r.Events()
	if len(events) != 1 || events[0].ID == "" || events[0].Time.IsZero() {
		t.Fatal("service did not complete event")
	}
}
