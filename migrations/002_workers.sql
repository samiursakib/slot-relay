BEGIN;

CREATE TABLE workers (
    id text PRIMARY KEY,
    slots integer NOT NULL CHECK (slots = 1),
    last_heartbeat_at timestamptz NOT NULL DEFAULT now()
);

ALTER TABLE attempts ADD COLUMN worker_instance_id text REFERENCES workers (id);

CREATE UNIQUE INDEX attempts_one_active_per_worker ON attempts (worker_instance_id)
    WHERE finished_at IS NULL AND worker_instance_id IS NOT NULL;

COMMIT;
