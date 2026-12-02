-- +goose Up
ALTER TABLE upload_sessions ADD COLUMN next_check_at timestamptz NOT NULL DEFAULT (clock_timestamp()+interval '60 seconds'),
    ADD COLUMN cleanup_at timestamptz, ADD COLUMN reconciled boolean NOT NULL DEFAULT false;
CREATE INDEX upload_reconciliation_due_idx ON upload_sessions(next_check_at,id)
    WHERE state='PENDING' OR (state='ABORTED' AND cleanup_at IS NULL);
ALTER TABLE files ADD COLUMN delete_check_at timestamptz;
CREATE INDEX file_deletion_due_idx ON files(delete_check_at,id) WHERE status='DELETING';
CREATE TABLE delivery_attempts (
    lease_token uuid PRIMARY KEY,
    file_id uuid NOT NULL REFERENCES files(id),
    object_bucket text NOT NULL,
    object_prefix text NOT NULL,
    next_check_at timestamptz NOT NULL DEFAULT (clock_timestamp()+interval '10 minutes')
);
CREATE INDEX delivery_attempts_due_idx ON delivery_attempts(next_check_at,lease_token);
CREATE TABLE job_replays (
    id uuid PRIMARY KEY,
    job_id uuid NOT NULL REFERENCES media_jobs(id),
    operator_id text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
GRANT SELECT, INSERT, UPDATE, DELETE ON delivery_attempts TO blob_runtime;
GRANT INSERT ON job_replays TO blob_runtime;

-- +goose Down
DROP TABLE job_replays, delivery_attempts;
DROP INDEX file_deletion_due_idx, upload_reconciliation_due_idx;
ALTER TABLE files DROP COLUMN delete_check_at;
ALTER TABLE upload_sessions DROP COLUMN next_check_at, DROP COLUMN cleanup_at, DROP COLUMN reconciled;
