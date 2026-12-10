package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/samiursakib/slot-relay/internal/jobs"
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
	db, err := store.Open(startup, os.Getenv("DATABASE_URL"))
	cancel()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()

	log.Printf("worker %s polling for jobs", workerID)
	poll := time.NewTicker(500 * time.Millisecond)
	defer poll.Stop()
	for ctx.Err() == nil {
		// Let an in-flight claim resolve during graceful shutdown.
		claimCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		claim, err := db.Claim(claimCtx, workerID)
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
