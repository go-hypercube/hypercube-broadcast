// A native bearer client. Browser clients use the ticket exchange instead.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"time"

	sdk "github.com/coder/websocket"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "websocket client failed")
		os.Exit(1)
	}
}

func run() error {
	endpoint := flag.String("url", "ws://127.0.0.1:8081/broadcast/ws?channel=room.7", "socket URL (no credentials)")
	room := flag.String("room", "7", "room ID")
	text := flag.String("text", "Hello", "chat text")
	flag.Parse()
	token := os.Getenv("BROADCAST_EXAMPLE_TOKEN")
	if token == "" {
		return errors.New("bearer token is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	socket, _, err := sdk.Dial(ctx, *endpoint, &sdk.DialOptions{Subprotocols: []string{"hypercube.broadcast.v1"}, HTTPHeader: http.Header{"Authorization": {"Bearer " + token}}})
	if err != nil {
		return err
	}
	defer func() { _ = socket.CloseNow() }()
	socket.SetReadLimit(65536 + 8192)
	_, raw, err := socket.Read(ctx)
	if err != nil {
		return err
	}
	var ready struct{ Type string }
	if json.Unmarshal(raw, &ready) != nil || ready.Type != "stream.ready" {
		return errors.New("missing readiness")
	}
	command, err := json.Marshal(map[string]any{"type": "request", "id": "1", "action": "chat.send", "data": map[string]string{"roomId": *room, "text": *text}})
	if err != nil {
		return err
	}
	if err = socket.Write(ctx, sdk.MessageText, command); err != nil {
		return err
	}
	for {
		_, raw, err = socket.Read(ctx)
		if err != nil {
			return err
		}
		var response struct {
			Type string `json:"type"`
			ID   string `json:"id"`
		}
		if json.Unmarshal(raw, &response) != nil {
			return errors.New("invalid response")
		}
		if response.ID == "1" {
			if response.Type != "result" {
				return errors.New("request rejected or outcome unknown")
			}
			fmt.Println("request completed")
			return nil
		}
	}
}
