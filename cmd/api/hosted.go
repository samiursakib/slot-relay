package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"time"

	"github.com/samiursakib/slot-relay/internal/store"
	"github.com/samiursakib/slot-relay/internal/worker"
)

func listenAddress(publicDemo bool) (string, error) {
	if addr := os.Getenv("HTTP_ADDR"); addr != "" {
		return addr, nil
	}
	if publicDemo {
		port := os.Getenv("PORT")
		if port == "" {
			return "", fmt.Errorf("public demo requires HTTP_ADDR or PORT")
		}
		host := os.Getenv("IP")
		if host == "" {
			host = os.Getenv("HOST")
		}
		return net.JoinHostPort(host, port), nil
	}
	return "127.0.0.1:8080", nil
}

func startHostedWorkers(ctx context.Context, db *store.Postgres) (<-chan error, <-chan struct{}) {
	failed := make(chan error, 2)
	done := make(chan struct{}, 3)
	for _, name := range []string{"demo-worker-1", "demo-worker-2"} {
		go func() {
			defer func() { done <- struct{}{} }()
			if err := worker.Run(ctx, db, name); err != nil && ctx.Err() == nil {
				failed <- fmt.Errorf("%s stopped: %w", name, err)
			}
		}()
	}
	go func() {
		defer func() { done <- struct{}{} }()
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for {
			prune, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := db.PrunePublicDemo(prune)
			cancel()
			if err != nil && ctx.Err() == nil {
				log.Printf("prune demo records: %v", err)
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return failed, done
}
