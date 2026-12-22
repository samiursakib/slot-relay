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
var ErrQueueFull = errors.New("job queue is full")
var ErrSubmissionRate = errors.New("demo submission limit reached; try again shortly")

// Reserve this transaction advisory lock for submission admission.
const admissionLockID int64 = 0x736c6f7472656c61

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
	return db.submit(ctx, kind, nil)
}

func (db *Postgres) SubmitPublicJob(ctx context.Context, kind string, tokenHash []byte) (scheduler.Job, error) {
	return db.submit(ctx, kind, tokenHash)
}

func (db *Postgres) submit(ctx context.Context, kind string, tokenHash []byte) (scheduler.Job, error) {
	job := scheduler.Job{Kind: kind, Attempts: []scheduler.Attempt{}}
	err := pgx.BeginTxFunc(ctx, db.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", admissionLockID); err != nil {
			return err
		}
		if tokenHash != nil {
			var limited bool
			err := tx.QueryRow(ctx, `
				SELECT count(*) >= $1 FROM (
					SELECT 1 FROM jobs WHERE created_at > statement_timestamp() - interval '1 minute'
					LIMIT $1
				) AS recent`, publicSubmissionsPerMinute).Scan(&limited)
			if err != nil {
				return err
			}
			if limited {
				return ErrSubmissionRate
			}
		}
		// A separate statement sees submissions committed while this transaction waited for the lock.
		err := tx.QueryRow(ctx, `
			INSERT INTO jobs (kind, cancellation_token_hash, created_at)
			SELECT $1, $3, statement_timestamp() WHERE (
				SELECT count(*) FROM (
					SELECT 1 FROM jobs WHERE status IN ('queued', 'running') LIMIT $2
				) AS outstanding
			) < $2
			RETURNING id, status, created_at`, kind, scheduler.MaxOutstandingJobs, tokenHash).
			Scan(&job.ID, &job.Status, &job.CreatedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrQueueFull
		}
		return err
	})
	if err != nil {
		return scheduler.Job{}, err
	}
	return job, nil
}

func (db *Postgres) Job(ctx context.Context, id int64) (scheduler.Job, error) {
	var job scheduler.Job
	err := db.pool.QueryRow(ctx, `
		SELECT id, kind, status, created_at, result, error,
			COALESCE((
				SELECT jsonb_agg(to_jsonb(a) - 'job_id' - 'worker_instance_id' ORDER BY a.id)
				FROM attempts a WHERE a.job_id = jobs.id
			), '[]'::jsonb),
			(SELECT jsonb_build_object('attempt_id', u.attempt_id, 'elapsed_ms', u.elapsed_ms)
			 FROM job_usage u WHERE u.job_id = jobs.id)
		FROM jobs WHERE id = $1`, id).
		Scan(&job.ID, &job.Kind, &job.Status, &job.CreatedAt, &job.Result, &job.Error, &job.Attempts, &job.Usage)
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
