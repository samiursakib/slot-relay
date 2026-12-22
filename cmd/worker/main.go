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
		sweep, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := db.RecoverExpired(sweep)
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Printf("recover expired jobs: %v", err)
		}
		if ctx.Err() != nil {
			break
		}
		// Let an in-flight claim resolve during graceful shutdown.
		claimCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		claim, err := db.Claim(claimCtx, workerID, instanceID)
		cancel()
		switch {
		case errors.Is(err, store.ErrNoJob):
		case err != nil:
			log.Printf("claim job: %v", err)
		default:
			if err := execute(ctx, db, claim); err != nil {
				return err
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

func execute(ctx context.Context, db *store.Postgres, claim scheduler.Claim) error {
	jobCtx, cancelJob := context.WithTimeout(ctx, 30*time.Second)
	defer cancelJob()
	renewCtx, stopRenewal := context.WithCancel(jobCtx)
	renewed := make(chan error, 1)
	go func() {
		err := renewLease(renewCtx, db, claim)
		if err != nil {
			cancelJob()
		}
		renewed <- err
	}()

	result, runErr := jobs.Run(jobCtx, claim.Kind)
	stopRenewal()
	if err := <-renewed; err != nil {
		log.Printf("stop job %d after lease renewal failed: %v", claim.JobID, err)
		return nil
	}
	if ctx.Err() != nil {
		return nil
	}

	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	err := db.Finish(finishCtx, claim, result, runErr)
	switch {
	case errors.Is(err, store.ErrLeaseLost):
		log.Printf("discard result for job %d: %v", claim.JobID, err)
	case err != nil:
		return fmt.Errorf("finish job %d: %w", claim.JobID, err)
	case runErr != nil:
		log.Printf("job %d failed: %v", claim.JobID, runErr)
	default:
		log.Printf("job %d completed", claim.JobID)
	}
	return nil
}

func renewLease(ctx context.Context, db *store.Postgres, claim scheduler.Claim) error {
	ticker := time.NewTicker(scheduler.LeaseRenewInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			renewal, cancel := context.WithTimeout(ctx, 2*time.Second)
			err := db.RenewLease(renewal, claim)
			cancel()
			if err != nil && ctx.Err() == nil {
				return err
			}
		}
	}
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
