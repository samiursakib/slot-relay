package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/samiursakib/slot-relay/internal/jobs"
	"github.com/samiursakib/slot-relay/internal/scheduler"
	"github.com/samiursakib/slot-relay/internal/store"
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
	defer cancel()
	db, err := store.Open(startup, os.Getenv("DATABASE_URL"))
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()

	instanceID := rand.Text()
	if err := db.RegisterWorker(startup, instanceID); err != nil {
		return fmt.Errorf("register worker: %w", err)
	}
	cancel()

	heartbeatCtx, stopHeartbeat := context.WithCancel(ctx)
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		sendHeartbeats(heartbeatCtx, db, instanceID)
	}()
	defer func() {
		stopHeartbeat()
		<-heartbeatDone
	}()

	log.Printf("worker %s (instance %s) polling for jobs", workerID, instanceID)
	poll := time.NewTicker(500 * time.Millisecond)
	defer poll.Stop()
	for ctx.Err() == nil {
		// Let an in-flight claim resolve during graceful shutdown.
		claimCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		claim, err := db.Claim(claimCtx, workerID, instanceID)
		cancel()
		switch {
		case errors.Is(err, store.ErrNoJob):
		case err != nil:
			log.Printf("claim job: %v", err)
		default:
			jobCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			result, runErr := jobs.Run(jobCtx, claim.Kind)
			cancel()

			finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			err := db.Finish(finishCtx, claim, result, runErr)
			cancel()
			if err != nil {
				return fmt.Errorf("finish job %d: %w", claim.JobID, err)
			}
			if runErr != nil {
				log.Printf("job %d failed: %v", claim.JobID, runErr)
			} else {
				log.Printf("job %d completed", claim.JobID)
			}
			continue
		}

		select {
		case <-ctx.Done():
			return nil
		case <-poll.C:
		}
	}
	return nil
}

func sendHeartbeats(ctx context.Context, db *store.Postgres, instanceID string) {
	ticker := time.NewTicker(scheduler.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			heartbeat, cancel := context.WithTimeout(ctx, 2*time.Second)
			err := db.Heartbeat(heartbeat, instanceID)
			cancel()
			if err != nil && ctx.Err() == nil {
				log.Printf("heartbeat for %s: %v", instanceID, err)
			}
		}
	}
}
