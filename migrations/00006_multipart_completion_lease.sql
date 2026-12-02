-- +goose Up
ALTER TABLE upload_sessions ADD COLUMN completion_lease uuid, ADD COLUMN completion_lease_until timestamptz,
    ADD CONSTRAINT upload_completion_lease_pair CHECK ((completion_lease IS NULL) = (completion_lease_until IS NULL));

-- +goose Down
ALTER TABLE upload_sessions DROP CONSTRAINT upload_completion_lease_pair,
    DROP COLUMN completion_lease, DROP COLUMN completion_lease_until;
