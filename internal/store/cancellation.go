package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/samiursakib/slot-relay/internal/scheduler"
)

var ErrJobTerminal = errors.New("job already completed or failed")

func (db *Postgres) CancelJob(ctx context.Context, id int64) error {
	return pgx.BeginFunc(ctx, db.pool, func(tx pgx.Tx) error {
		var status scheduler.Status
		err := tx.QueryRow(ctx, "SELECT status FROM jobs WHERE id = $1 FOR UPDATE", id).Scan(&status)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return ErrNotFound
		case err != nil:
			return err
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
