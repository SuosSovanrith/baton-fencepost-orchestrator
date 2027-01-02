-- V2: leases and fencing tokens (S4).
--
-- The lease lives on the task_run row, so a guarded UPDATE checks state and token on one locked row.
--   fencing_token    last token granted for this task; a claim increments it in the granting statement
--   lease_owner      worker holding the lease
--   lease_expires_at compared with NOW() only. NULL on a LEASED/RUNNING row (left by S3) counts as expired
--   published_at     last time a wake-up for this QUEUED task was published; reset to NULL on every entry to QUEUED
ALTER TABLE task_run
    ADD COLUMN fencing_token    bigint      NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
    ADD COLUMN lease_owner      text,
    ADD COLUMN lease_expires_at timestamptz,
    ADD COLUMN published_at     timestamptz;

-- Token a transition was made under; NULL for moves that involve no lease.
ALTER TABLE transition_log
    ADD COLUMN fencing_token bigint;

CREATE INDEX task_run_lease_idx ON task_run (lease_expires_at) WHERE state IN ('LEASED', 'RUNNING');
CREATE INDEX task_run_queued_idx ON task_run (published_at) WHERE state = 'QUEUED';
