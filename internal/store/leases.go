package store

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/samiursakib/slot-relay/internal/scheduler"
)

var ErrLeaseLost = errors.New("attempt lease is no longer active")

// Lock the job before touching its attempt, as the recovery query does.
func lockRunningJob(ctx context.Context, tx pgx.Tx, id int64) error {
	var lockedID int64
	err := tx.QueryRow(ctx, "SELECT id FROM jobs WHERE id = $1 AND status = 'running' FOR UPDATE", id).Scan(&lockedID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrLeaseLost
	}
	return err
}

func (db *Postgres) RenewLease(ctx context.Context, claim scheduler.Claim) error {
	return pgx.BeginFunc(ctx, db.pool, func(tx pgx.Tx) error {
		if err := lockRunningJob(ctx, tx, claim.JobID); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `
			UPDATE attempts SET lease_expires_at = clock_timestamp() + make_interval(secs => $3)
			WHERE id = $1 AND job_id = $2 AND finished_at IS NULL
				AND lease_expires_at > clock_timestamp()`,
			claim.AttemptID, claim.JobID, scheduler.LeaseDuration.Seconds())
		if err == nil && tag.RowsAffected() == 0 {
			return ErrLeaseLost
		}
		return err
	})
}

func (db *Postgres) Finish(ctx context.Context, claim scheduler.Claim, result json.RawMessage, runErr error) error {
	status := scheduler.Completed
	var jobError *string
	if runErr != nil {
		status = scheduler.Failed
		message := runErr.Error()
		jobError = &message
		result = nil
	}
	return pgx.BeginTxFunc(ctx, db.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if err := lockRunningJob(ctx, tx, claim.JobID); err != nil {
			if runErr == nil && errors.Is(err, ErrLeaseLost) {
				var accepted bool
				replayErr := tx.QueryRow(ctx, `
					SELECT EXISTS (
						SELECT 1 FROM job_usage WHERE job_id = $1 AND attempt_id = $2
					)`, claim.JobID, claim.AttemptID).Scan(&accepted)
				if replayErr != nil || accepted {
					return replayErr
				}
			}
			return err
		}
		tag, err := tx.Exec(ctx, `
			WITH finished AS (
				UPDATE attempts SET finished_at = clock_timestamp(), error = $4
				WHERE id = $1 AND job_id = $2 AND finished_at IS NULL
					AND lease_expires_at > clock_timestamp()
				RETURNING id, job_id, started_at, finished_at
			), recorded AS (
				INSERT INTO job_usage (job_id, attempt_id, elapsed_ms)
				SELECT job_id, id, GREATEST(0, floor(extract(epoch FROM (finished_at - started_at)) * 1000)::bigint)
				FROM finished WHERE $3 = 'completed'
			)
			UPDATE jobs SET status = $3, error = $4, result = $5
			FROM finished WHERE jobs.id = finished.job_id`,
			claim.AttemptID, claim.JobID, status, jobError, result)
		if err == nil && tag.RowsAffected() == 0 {
			return ErrLeaseLost
		}
		return err
	})
}

func (db *Postgres) RecoverExpired(ctx context.Context) error {
	_, err := db.pool.Exec(ctx, `
		WITH expired AS MATERIALIZED (
			SELECT j.id AS job_id, a.id AS attempt_id
			FROM attempts a JOIN jobs j ON j.id = a.job_id
			WHERE a.finished_at IS NULL AND a.lease_expires_at <= statement_timestamp()
				AND j.status = 'running'
			ORDER BY a.lease_expires_at, j.id
			LIMIT 25 FOR UPDATE OF j SKIP LOCKED
		), closed AS (
			UPDATE attempts a SET finished_at = clock_timestamp(), error = 'lease expired'
			FROM expired e WHERE a.id = e.attempt_id AND a.finished_at IS NULL
				AND a.lease_expires_at <= clock_timestamp()
			RETURNING a.job_id
		)
		UPDATE jobs j
		SET (status, error) = (
			SELECT CASE WHEN count(*) >= $1 THEN 'failed' ELSE 'queued' END,
				CASE WHEN count(*) >= $1 THEN 'attempt limit reached after lease expiry' END
			FROM attempts a WHERE a.job_id = j.id
		)
		FROM closed WHERE j.id = closed.job_id`, scheduler.MaxAttempts)
	return err
}
