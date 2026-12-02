-- +goose Up
ALTER TABLE files ADD COLUMN retention_until timestamptz,
    ADD COLUMN delete_requested_at timestamptz, ADD COLUMN deleted_at timestamptz;
CREATE TABLE file_bindings (
    id uuid PRIMARY KEY,
    file_id uuid NOT NULL REFERENCES files (id),
    owning_service text NOT NULL,
    resource_type text NOT NULL,
    resource_id text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (file_id, owning_service, resource_type, resource_id)
);
GRANT SELECT, INSERT, UPDATE, DELETE ON file_bindings TO blob_runtime;

-- +goose Down
DROP TABLE file_bindings;
ALTER TABLE files DROP COLUMN retention_until, DROP COLUMN delete_requested_at, DROP COLUMN deleted_at;
