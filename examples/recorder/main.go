// Command recorder demonstrates publication without an application or backend.
package main

import (
	"context"
	"fmt"
	"log"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/broadcasttest"
)

// main completes one event through Service and inspects an independent snapshot.
func main() {
	r := broadcasttest.NewRecorder()
	s, err := broadcast.NewService(broadcast.Options{Publisher: r})
	if err != nil {
		log.Fatal(err)
	}
	if err = s.Publish(context.Background(), broadcast.Event{Channel: "orders:1", Name: "changed", Data: []byte(`{"status":"ready"}`)}); err != nil {
		log.Fatal(err)
	}
	for _, e := range r.Events() {
		fmt.Printf("%s %s %s\n", e.Channel, e.Name, e.Data)
	}
}
