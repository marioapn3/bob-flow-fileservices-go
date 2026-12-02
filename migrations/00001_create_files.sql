-- +goose Up
CREATE TABLE files (
    id uuid PRIMARY KEY,
    owner_id text NOT NULL CHECK (owner_id <> ''),
    purpose text NOT NULL CHECK (purpose <> ''),
    visibility text NOT NULL CHECK (visibility IN ('public', 'private')),
    status text NOT NULL DEFAULT 'PENDING_UPLOAD'
        CHECK (status IN ('PENDING_UPLOAD', 'UPLOADED', 'EXPIRED', 'PROCESSING', 'READY',
                          'REJECTED', 'FAILED', 'DELETING', 'DELETED')),
    created_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX files_owner_created_idx ON files (owner_id, created_at DESC, id DESC);
GRANT SELECT ON files TO blob_runtime;

-- +goose Down
DROP TABLE files;
