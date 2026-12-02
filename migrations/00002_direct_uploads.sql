-- +goose Up
ALTER TABLE files
    ADD COLUMN source_bucket text,
    ADD COLUMN source_key text UNIQUE,
    ADD COLUMN source_version text,
    ADD COLUMN source_size bigint CHECK (source_size > 0),
    ADD CHECK ((source_bucket IS NULL) = (source_key IS NULL)),
    ADD CHECK ((source_version IS NULL) = (source_size IS NULL)),
    ADD UNIQUE (owner_id, id);

CREATE TABLE upload_sessions (
    id uuid PRIMARY KEY,
    file_id uuid NOT NULL UNIQUE,
    owner_id text NOT NULL,
    FOREIGN KEY (owner_id, file_id) REFERENCES files (owner_id, id),
    init_key text NOT NULL,
    init_hash bytea NOT NULL CHECK (octet_length(init_hash) = 32),
    UNIQUE (owner_id, init_key),
    content_type text NOT NULL,
    expected_size bigint NOT NULL CHECK (expected_size > 0),
    expected_sha256 text NOT NULL,
    part_size bigint CHECK (part_size > 0 AND part_size < expected_size),
    multipart_upload_id text CHECK (part_size IS NOT NULL OR multipart_upload_id IS NULL),
    expires_at timestamptz NOT NULL DEFAULT (statement_timestamp() + interval '24 hours'),
    state text NOT NULL DEFAULT 'PENDING' CHECK (state IN ('PENDING', 'COMPLETED', 'ABORTED', 'REJECTED')),
    completion_hash bytea CHECK (octet_length(completion_hash) = 32),
    CHECK ((state IN ('COMPLETED', 'REJECTED')) = (completion_hash IS NOT NULL))
);
CREATE INDEX upload_sessions_pending_expiry_idx ON upload_sessions (expires_at, id) WHERE state = 'PENDING';

CREATE TABLE media_jobs (
    id uuid PRIMARY KEY,
    file_id uuid NOT NULL REFERENCES files (id),
    source_version text NOT NULL,
    profile_version integer NOT NULL CHECK (profile_version > 0),
    job_type text NOT NULL CHECK (job_type IN ('image', 'video')),
    status text NOT NULL DEFAULT 'QUEUED'
        CHECK (status IN ('QUEUED', 'RUNNING', 'RETRY_WAIT', 'SUCCEEDED', 'DEAD', 'CANCELLED')),
    available_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    UNIQUE (file_id, source_version, profile_version, job_type)
);
CREATE INDEX media_jobs_due_idx ON media_jobs (available_at, id) WHERE status IN ('QUEUED', 'RETRY_WAIT');

CREATE TABLE outbox_events (
    id uuid PRIMARY KEY,
    aggregate_id uuid NOT NULL REFERENCES files (id),
    event_type text NOT NULL,
    payload jsonb NOT NULL,
    available_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    published_at timestamptz
);
CREATE INDEX outbox_events_due_idx ON outbox_events (available_at, id) WHERE published_at IS NULL;

GRANT INSERT, UPDATE ON files TO blob_runtime;
GRANT SELECT, INSERT, UPDATE ON upload_sessions TO blob_runtime;
GRANT SELECT, INSERT ON media_jobs, outbox_events TO blob_runtime;

-- +goose Down
REVOKE INSERT, UPDATE ON files FROM blob_runtime;
DROP TABLE outbox_events, media_jobs, upload_sessions;
ALTER TABLE files
    DROP CONSTRAINT files_owner_id_id_key,
    DROP COLUMN source_bucket,
    DROP COLUMN source_key,
    DROP COLUMN source_version,
    DROP COLUMN source_size;
