package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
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
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	db, err := store.Open(startup, os.Getenv("DATABASE_URL"))
	cancel()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()

	publicDemo := os.Getenv("SLOT_RELAY_PUBLIC_DEMO") == "1"
	addr, err := listenAddress(publicDemo)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	defer listener.Close()
	server := &http.Server{
		Addr: addr, Handler: routes(db, publicDemo), ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second,
	}
	done := make(chan error, 1)
	go func() {
		log.Printf("API listening on %s", listener.Addr())
		done <- server.Serve(listener)
	}()
	var workerFailure <-chan error
	if publicDemo {
		workerCtx, stopWorkers := context.WithCancel(ctx)
		failed, stopped := startHostedWorkers(workerCtx, db)
		workerFailure = failed
		defer func() {
			stopWorkers()
			for range 3 {
				<-stopped
			}
		}()
	}
	var runErr error
	select {
	case runErr = <-done:
	case runErr = <-workerFailure:
	case <-ctx.Done():
	}
	shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	return errors.Join(runErr, server.Shutdown(shutdown))
}

func routes(db *store.Postgres, publicDemo bool) *gin.Engine {
	router := gin.Default()
	router.SetTrustedProxies(nil)
	registerDashboard(router)
	router.GET("/demo-config", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"cancellation_token_required": publicDemo})
	})
	router.GET("/healthz", func(c *gin.Context) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
		defer cancel()
		if err := db.Ping(ctx); err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "unavailable"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})
	router.GET("/workers", func(c *gin.Context) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
		defer cancel()
		workers, err := db.Workers(ctx)
		if err != nil {
			c.Error(err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "could not list workers"})
			return
		}
		c.JSON(http.StatusOK, workers)
	})
	router.POST("/jobs", func(c *gin.Context) {
		var request struct {
			Kind string `json:"kind" binding:"required"`
		}
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 4096)
		if err := c.ShouldBindJSON(&request); err != nil || request.Kind != scheduler.AnalyzeDataset {
			c.JSON(http.StatusBadRequest, gin.H{"error": "kind must be analyze_dataset"})
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
		defer cancel()
		var job scheduler.Job
		var err error
		var token string
		if publicDemo {
			token = rand.Text()
			hash := sha256.Sum256([]byte(token))
			job, err = db.SubmitPublicJob(ctx, request.Kind, hash[:])
		} else {
			job, err = db.Submit(ctx, request.Kind)
		}
		if errors.Is(err, store.ErrQueueFull) || errors.Is(err, store.ErrSubmissionRate) {
			c.JSON(http.StatusTooManyRequests, gin.H{"error": err.Error()})
			return
		}
		if err != nil {
			c.Error(err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "could not submit job"})
			return
		}
		c.Header("Location", fmt.Sprintf("/jobs/%d", job.ID))
		c.Header("Cache-Control", "no-store")
		c.JSON(http.StatusAccepted, struct {
			scheduler.Job
			CancellationToken string `json:"cancellation_token,omitempty"`
		}{job, token})
	})
	router.POST("/jobs/:id/cancel", func(c *gin.Context) {
		id, err := strconv.ParseInt(c.Param("id"), 10, 64)
		if err != nil || id < 1 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "job ID must be a positive integer"})
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
		defer cancel()
		if publicDemo {
			hash := sha256.Sum256([]byte(c.GetHeader("X-Job-Cancellation-Token")))
			err = db.CancelPublicJob(ctx, id, hash[:])
		} else {
			err = db.CancelJob(ctx, id)
		}
		switch {
		case errors.Is(err, store.ErrNotFound):
			c.JSON(http.StatusNotFound, gin.H{"error": "job not found"})
		case errors.Is(err, store.ErrJobTerminal):
			c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
		case errors.Is(err, store.ErrCancellationForbidden):
			c.JSON(http.StatusForbidden, gin.H{"error": err.Error()})
		case err != nil:
			c.Error(err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "could not cancel job"})
		default:
			c.JSON(http.StatusOK, gin.H{"id": id, "status": scheduler.Cancelled})
		}
	})
	router.GET("/jobs/:id", func(c *gin.Context) {
		id, err := strconv.ParseInt(c.Param("id"), 10, 64)
		if err != nil || id < 1 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "job ID must be a positive integer"})
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
		defer cancel()
		job, err := db.Job(ctx, id)
		switch {
		case errors.Is(err, store.ErrNotFound):
			c.JSON(http.StatusNotFound, gin.H{"error": "job not found"})
		case err != nil:
			c.Error(err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "could not retrieve job"})
		default:
			c.JSON(http.StatusOK, job)
		}
	})
	return router
}
