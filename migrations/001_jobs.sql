BEGIN;

CREATE TABLE jobs (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind text NOT NULL,
    status text NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued', 'running', 'completed', 'failed')),
    created_at timestamptz NOT NULL DEFAULT now(),
    result jsonb,
    error text
);

CREATE INDEX jobs_queue ON jobs (id) WHERE status = 'queued';

CREATE TABLE attempts (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    job_id bigint NOT NULL REFERENCES jobs (id),
    worker_id text NOT NULL,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    error text
);

CREATE INDEX attempts_job_id ON attempts (job_id, id);
CREATE UNIQUE INDEX attempts_one_active_per_job ON attempts (job_id)
    WHERE finished_at IS NULL;

COMMIT;
