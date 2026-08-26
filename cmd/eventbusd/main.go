package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/LYH2263/go-eventbus"
	"github.com/LYH2263/go-eventbus/console"
)

func main() {
	addr := ":8230"
	if v := os.Getenv("EVENTBUSD_ADDR"); v != "" {
		addr = v
	}
	h := eventbus.New()
	srv := console.NewServer(h, addr)
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	log.Printf("eventbusd listening on %s", addr)
	if err := srv.Start(ctx); err != nil && err != context.Canceled {
		log.Fatalf("server: %v", err)
	}
	_ = h.Close()
}
