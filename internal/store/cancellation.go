package store

import (
	"context"
	"crypto/subtle"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/samiursakib/slot-relay/internal/scheduler"
)

var ErrJobTerminal = errors.New("job already completed or failed")
var ErrCancellationForbidden = errors.New("a valid cancellation token is required")

func (db *Postgres) CancelJob(ctx context.Context, id int64) error {
	return db.cancelJob(ctx, id, nil)
}

func (db *Postgres) CancelPublicJob(ctx context.Context, id int64, tokenHash []byte) error {
	return db.cancelJob(ctx, id, tokenHash)
}

func (db *Postgres) cancelJob(ctx context.Context, id int64, tokenHash []byte) error {
	return pgx.BeginFunc(ctx, db.pool, func(tx pgx.Tx) error {
		var status scheduler.Status
		var storedHash []byte
		err := tx.QueryRow(ctx, "SELECT status, cancellation_token_hash FROM jobs WHERE id = $1 FOR UPDATE", id).
			Scan(&status, &storedHash)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return ErrNotFound
		case err != nil:
			return err
		}
		if subtle.ConstantTimeCompare(storedHash, tokenHash) != 1 {
			return ErrCancellationForbidden
		}

		switch status {
		case scheduler.Cancelled:
			return nil
		case scheduler.Queued, scheduler.Running:
			_, err := tx.Exec(ctx, `
				WITH closed AS (
					UPDATE attempts SET finished_at = clock_timestamp(), error = 'job cancelled'
					WHERE job_id = $1 AND finished_at IS NULL
				)
				UPDATE jobs SET status = 'cancelled', error = NULL, result = NULL WHERE id = $1`, id)
			return err
		default:
			return ErrJobTerminal
		}
	})
}
