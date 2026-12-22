package store

import (
	"context"
	"fmt"

	"github.com/samiursakib/slot-relay/internal/scheduler"
)

func (db *Postgres) RegisterWorker(ctx context.Context, id string) error {
	_, err := db.pool.Exec(ctx, "INSERT INTO workers (id, slots) VALUES ($1, $2)", id, scheduler.WorkerSlots)
	return err
}

func (db *Postgres) Heartbeat(ctx context.Context, id string) error {
	tag, err := db.pool.Exec(ctx, "UPDATE workers SET last_heartbeat_at = now() WHERE id = $1", id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("worker %s is not registered", id)
	}
	return nil
}

func (db *Postgres) Workers(ctx context.Context) ([]scheduler.Worker, error) {
	rows, err := db.pool.Query(ctx, `
		SELECT w.id, w.slots, w.last_heartbeat_at,
			CASE
				WHEN w.last_heartbeat_at <= now() - make_interval(secs => $1) THEN 'offline'
				WHEN EXISTS (
					SELECT 1 FROM attempts a
					WHERE a.worker_instance_id = w.id AND a.finished_at IS NULL
				) THEN 'busy'
				ELSE 'available'
			END
		FROM workers w ORDER BY w.id`, scheduler.HeartbeatTimeout.Seconds())
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	workers := []scheduler.Worker{}
	for rows.Next() {
		var worker scheduler.Worker
		if err := rows.Scan(&worker.ID, &worker.Slots, &worker.LastHeartbeatAt, &worker.Status); err != nil {
			return nil, err
		}
		workers = append(workers, worker)
	}
	return workers, rows.Err()
}
