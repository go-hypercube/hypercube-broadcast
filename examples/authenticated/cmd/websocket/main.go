package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/go-hypercube/hypercube-broadcast/examples/authenticated/internal/exampleapp"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		slog.Error("broadcast example stopped", "error", err)
		os.Exit(1)
	}
}
func run(ctx context.Context) error { return exampleapp.RunWebSocketServer(ctx, os.Args[1:]) }
