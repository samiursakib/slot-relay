package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/samiursakib/slot-relay/internal/scheduler"
)

var ErrNotFound = errors.New("job not found")
var ErrNoJob = errors.New("no queued job")

type Postgres struct {
	pool *pgxpool.Pool
}

func Open(ctx context.Context, databaseURL string) (*Postgres, error) {
	if databaseURL == "" {
		return nil, errors.New("DATABASE_URL is required")
	}
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Postgres{pool: pool}, nil
}

func (db *Postgres) Close() {
	db.pool.Close()
}

func (db *Postgres) Ping(ctx context.Context) error {
	return db.pool.Ping(ctx)
}

func (db *Postgres) Submit(ctx context.Context, kind string) (scheduler.Job, error) {
	job := scheduler.Job{Kind: kind, Attempts: []scheduler.Attempt{}}
	err := db.pool.QueryRow(ctx, `
		INSERT INTO jobs (kind) VALUES ($1)
		RETURNING id, status, created_at`, kind).
		Scan(&job.ID, &job.Status, &job.CreatedAt)
	return job, err
}

func (db *Postgres) Job(ctx context.Context, id int64) (scheduler.Job, error) {
	var job scheduler.Job
	err := db.pool.QueryRow(ctx, `
		SELECT id, kind, status, created_at, result, error,
			COALESCE((
				SELECT jsonb_agg(to_jsonb(a) - 'job_id' - 'worker_instance_id' ORDER BY a.id)
				FROM attempts a WHERE a.job_id = jobs.id
			), '[]'::jsonb)
		FROM jobs WHERE id = $1`, id).
		Scan(&job.ID, &job.Kind, &job.Status, &job.CreatedAt, &job.Result, &job.Error, &job.Attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return scheduler.Job{}, ErrNotFound
	}
	return job, err
}

func (db *Postgres) Claim(ctx context.Context, workerID, instanceID string) (scheduler.Claim, error) {
	var claim scheduler.Claim
	err := db.pool.QueryRow(ctx, `
		WITH claimed AS (
			UPDATE jobs SET status = 'running'
			WHERE id = (
				SELECT id FROM jobs WHERE status = 'queued' AND NOT EXISTS (
					SELECT 1 FROM attempts WHERE worker_instance_id = $2 AND finished_at IS NULL
				)
				ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED
			)
			RETURNING id, kind
		), started AS (
			INSERT INTO attempts (job_id, worker_id, worker_instance_id, lease_expires_at)
			SELECT id, $1, $2, clock_timestamp() + make_interval(secs => $3) FROM claimed
			RETURNING id, job_id
		)
		SELECT claimed.id, claimed.kind, started.id
		FROM claimed JOIN started ON started.job_id = claimed.id`, workerID, instanceID, scheduler.LeaseDuration.Seconds()).
		Scan(&claim.JobID, &claim.Kind, &claim.AttemptID)
	if errors.Is(err, pgx.ErrNoRows) {
		return scheduler.Claim{}, ErrNoJob
	}
	return claim, err
}
