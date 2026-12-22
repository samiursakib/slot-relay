BEGIN;

CREATE INDEX jobs_outstanding ON jobs (id) WHERE status IN ('queued', 'running');

COMMIT;
