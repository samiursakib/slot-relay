package store

import (
	"context"

	"github.com/jackc/pgx/v5"
)

const publicSubmissionsPerMinute = 30

// PrunePublicDemo removes a small batch of expired demo data per transaction.
func (db *Postgres) PrunePublicDemo(ctx context.Context) error {
	return pgx.BeginFunc(ctx, db.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT id FROM jobs
			WHERE created_at < now() - interval '7 days'
				AND status IN ('completed', 'failed', 'cancelled')
			ORDER BY created_at LIMIT 100 FOR UPDATE SKIP LOCKED`)
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		if err != nil {
			return err
		}
		if len(ids) > 0 {
			for _, query := range []string{
				"DELETE FROM job_usage WHERE job_id = ANY($1)",
				"DELETE FROM attempts WHERE job_id = ANY($1)",
				"DELETE FROM jobs WHERE id = ANY($1)",
			} {
				if _, err := tx.Exec(ctx, query, ids); err != nil {
					return err
				}
			}
		}
		_, err = tx.Exec(ctx, `
			DELETE FROM workers WHERE id IN (
				SELECT w.id FROM workers w
				WHERE w.last_heartbeat_at < now() - interval '7 days'
					AND NOT EXISTS (SELECT 1 FROM attempts a WHERE a.worker_instance_id = w.id)
				ORDER BY w.last_heartbeat_at LIMIT 100 FOR UPDATE OF w SKIP LOCKED
			)`)
		return err
	})
}
