package scheduler

import (
	"encoding/json"
	"time"
)

const AnalyzeDataset = "analyze_dataset"

const MaxOutstandingJobs = 100

type Status string

const (
	Queued    Status = "queued"
	Running   Status = "running"
	Completed Status = "completed"
	Failed    Status = "failed"
	Cancelled Status = "cancelled"
)

type Job struct {
	ID        int64           `json:"id"`
	Kind      string          `json:"kind"`
	Status    Status          `json:"status"`
	CreatedAt time.Time       `json:"created_at"`
	Result    json.RawMessage `json:"result,omitempty"`
	Error     *string         `json:"error,omitempty"`
	Attempts  []Attempt       `json:"attempts"`
	Usage     *Usage          `json:"usage,omitempty"`
}

type Usage struct {
	AttemptID int64 `json:"attempt_id"`
	ElapsedMS int64 `json:"elapsed_ms"`
}

type Attempt struct {
	ID             int64      `json:"id"`
	WorkerID       string     `json:"worker_id"`
	StartedAt      time.Time  `json:"started_at"`
	FinishedAt     *time.Time `json:"finished_at,omitempty"`
	LeaseExpiresAt *time.Time `json:"lease_expires_at,omitempty"`
	Error          *string    `json:"error,omitempty"`
}

type Claim struct {
	JobID     int64
	Kind      string
	AttemptID int64
}
