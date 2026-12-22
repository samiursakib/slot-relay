BEGIN;

ALTER TABLE jobs ADD COLUMN cancellation_token_hash bytea;
CREATE INDEX jobs_created_at ON jobs (created_at);

COMMIT;
