package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/samiursakib/slot-relay/internal/store"
	"github.com/samiursakib/slot-relay/internal/worker"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	workerID := os.Getenv("WORKER_ID")
	if workerID == "" {
		host, err := os.Hostname()
		if err != nil {
			return fmt.Errorf("get hostname: %w", err)
		}
		workerID = fmt.Sprintf("%s:%d", host, os.Getpid())
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	db, err := store.Open(startup, os.Getenv("DATABASE_URL"))
	cancel()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()

	return worker.Run(ctx, db, workerID)
}
