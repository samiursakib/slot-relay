package main

import (
	"context"
	"errors"
	"fmt"
	"log"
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

	addr := os.Getenv("HTTP_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8080"
	}
	server := &http.Server{
		Addr: addr, Handler: routes(db), ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second,
	}
	done := make(chan error, 1)
	go func() {
		log.Printf("API listening on %s", addr)
		done <- server.ListenAndServe()
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return server.Shutdown(shutdown)
	}
}

func routes(db *store.Postgres) *gin.Engine {
	router := gin.Default()
	router.SetTrustedProxies(nil)
	registerDashboard(router)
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
		job, err := db.Submit(ctx, request.Kind)
		if errors.Is(err, store.ErrQueueFull) {
			c.JSON(http.StatusTooManyRequests, gin.H{"error": err.Error()})
			return
		}
		if err != nil {
			c.Error(err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "could not submit job"})
			return
		}
		c.Header("Location", fmt.Sprintf("/jobs/%d", job.ID))
		c.JSON(http.StatusAccepted, job)
	})
	router.POST("/jobs/:id/cancel", func(c *gin.Context) {
		id, err := strconv.ParseInt(c.Param("id"), 10, 64)
		if err != nil || id < 1 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "job ID must be a positive integer"})
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
		defer cancel()
		switch err := db.CancelJob(ctx, id); {
		case errors.Is(err, store.ErrNotFound):
			c.JSON(http.StatusNotFound, gin.H{"error": "job not found"})
		case errors.Is(err, store.ErrJobTerminal):
			c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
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
