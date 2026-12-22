BEGIN;

CREATE TABLE job_usage (
    job_id bigint PRIMARY KEY REFERENCES jobs (id),
    attempt_id bigint NOT NULL UNIQUE REFERENCES attempts (id),
    elapsed_ms bigint NOT NULL CHECK (elapsed_ms >= 0)
);

COMMIT;
