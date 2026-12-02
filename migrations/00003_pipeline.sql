-- +goose Up
ALTER TABLE outbox_events ADD COLUMN lease_token uuid, ADD COLUMN lease_until timestamptz,
    ADD COLUMN attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0);
ALTER TABLE media_jobs ADD COLUMN lease_token uuid, ADD COLUMN lease_until timestamptz,
    ADD COLUMN attempt integer NOT NULL DEFAULT 0 CHECK (attempt >= 0), ADD COLUMN last_error text;
CREATE INDEX media_jobs_expired_lease_idx ON media_jobs (lease_until, id) WHERE status = 'RUNNING';
GRANT UPDATE ON media_jobs, outbox_events TO blob_runtime;
ALTER TABLE files ADD COLUMN width integer, ADD COLUMN height integer, ADD COLUMN duration_ms bigint;
CREATE TABLE file_variants (
    file_id uuid NOT NULL REFERENCES files (id),
    source_version text NOT NULL,
    profile_version integer NOT NULL,
    variant text NOT NULL,
    object_bucket text NOT NULL,
    object_key text NOT NULL UNIQUE,
    object_version text NOT NULL,
    width integer NOT NULL CHECK (width > 0),
    height integer NOT NULL CHECK (height > 0),
    size_bytes bigint NOT NULL CHECK (size_bytes > 0),
    PRIMARY KEY (file_id, source_version, profile_version, variant)
);
GRANT SELECT, INSERT ON file_variants TO blob_runtime;

-- +goose Down
DROP TABLE file_variants;
ALTER TABLE files DROP COLUMN width, DROP COLUMN height, DROP COLUMN duration_ms;
REVOKE UPDATE ON media_jobs, outbox_events FROM blob_runtime;
DROP INDEX media_jobs_expired_lease_idx;
ALTER TABLE media_jobs DROP COLUMN lease_token, DROP COLUMN lease_until, DROP COLUMN attempt, DROP COLUMN last_error;
ALTER TABLE outbox_events DROP COLUMN lease_token, DROP COLUMN lease_until, DROP COLUMN attempts;
