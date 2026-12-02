package access

import (
	"context"
	"errors"

	"blob-flow/internal/upload"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Repository struct{ DB *pgxpool.Pool }

func (r Repository) LookupDelivery(ctx context.Context, id, variant, owner, service, binding string) (Object, error) {
	var bucket, key, version, visibility string
	err := r.DB.QueryRow(ctx, `SELECT v.object_bucket,v.object_key,v.object_version,f.visibility
		FROM files f JOIN file_variants v ON v.file_id=f.id AND v.source_version=f.source_version
		WHERE f.id=$1 AND f.status='READY' AND v.variant=$2
		AND (($4='' AND (f.owner_id=$3 OR f.visibility='public'))
		 OR ($4<>'' AND EXISTS(SELECT 1 FROM file_bindings b WHERE b.id=$5 AND b.file_id=f.id AND b.owning_service=$4)))
		ORDER BY v.profile_version DESC LIMIT 1`, id, variant, owner, service, bindingID(binding)).Scan(&bucket, &key, &version, &visibility)
	if errors.Is(err, pgx.ErrNoRows) {
		return Object{}, upload.ErrNotFound
	}
	if err != nil {
		return Object{}, err
	}
	return Object{bucket, key, version, visibility}, nil
}
func (r Repository) Bind(ctx context.Context, fileID, service string, in BindRequest) (string, error) {
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback(ctx)
	var state, purpose string
	err = tx.QueryRow(ctx, `SELECT status,purpose FROM files WHERE id=$1 AND owner_id=$2 FOR UPDATE`, fileID, in.OwnerID).Scan(&state, &purpose)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", upload.ErrNotFound
	}
	if err != nil {
		return "", err
	}
	if state != "READY" || (in.ResourceType == "chat_message" && purpose != "chat_attachment") ||
		(in.ResourceType == "profile" && purpose != "avatar") {
		return "", upload.ErrConflict
	}
	var id string
	err = tx.QueryRow(ctx, `INSERT INTO file_bindings(id,file_id,owning_service,resource_type,resource_id)
		VALUES($1,$2,$3,$4,$5) ON CONFLICT(file_id,owning_service,resource_type,resource_id) DO UPDATE SET resource_id=EXCLUDED.resource_id
		RETURNING id`, uuid.NewString(), fileID, service, in.ResourceType, in.ResourceID).Scan(&id)
	if err != nil {
		return "", err
	}
	return id, tx.Commit(ctx)
}

func (r Repository) Release(ctx context.Context, fileID, service, binding string) error {
	_, err := r.DB.Exec(ctx, `DELETE FROM file_bindings WHERE id=$1 AND file_id=$2 AND owning_service=$3`, binding, fileID, service)
	return err
}

func (r Repository) Delete(ctx context.Context, fileID, owner string) error {
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var state string
	var retained bool
	err = tx.QueryRow(ctx, `SELECT status,COALESCE(retention_until>clock_timestamp(),false)
		FROM files WHERE id=$1 AND owner_id=$2 FOR UPDATE`, fileID, owner).Scan(&state, &retained)
	if errors.Is(err, pgx.ErrNoRows) {
		return upload.ErrNotFound
	}
	if err != nil {
		return err
	}
	switch state {
	case "DELETING", "DELETED":
		return nil
	case "READY", "FAILED", "REJECTED", "EXPIRED":
	default:
		return upload.ErrConflict
	}
	if retained {
		return upload.ErrConflict
	}
	result, err := tx.Exec(ctx, `UPDATE files SET status='DELETING',delete_requested_at=clock_timestamp(),updated_at=clock_timestamp()
		WHERE id=$1 AND NOT EXISTS(SELECT 1 FROM file_bindings WHERE file_id=$1)`, fileID)
	if err != nil {
		return err
	}
	if result.RowsAffected() == 0 {
		return upload.ErrConflict
	}
	return tx.Commit(ctx)
}

func bindingID(value string) any {
	if value == "" {
		return nil
	}
	return value
}
