BEGIN;

ALTER TABLE attempts ADD COLUMN lease_expires_at timestamptz;

-- Workers from before this migration must be stopped first.
UPDATE attempts SET lease_expires_at = now() WHERE finished_at IS NULL;

ALTER TABLE attempts ADD CONSTRAINT attempts_active_lease
    CHECK (finished_at IS NOT NULL OR lease_expires_at IS NOT NULL);

CREATE INDEX attempts_expired_leases ON attempts (lease_expires_at, job_id)
    WHERE finished_at IS NULL;

COMMIT;
