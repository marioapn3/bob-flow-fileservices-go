package maintenance

import (
	"context"
	"errors"
	"time"

	"blob-flow/internal/outbox"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Repository struct{ DB *pgxpool.Pool }

func (r Repository) ClaimDelete(ctx context.Context) (Deletion, bool, error) {
	var id, bucket, key, visibility string
	err := r.DB.QueryRow(ctx, `
		UPDATE files SET delete_check_at=clock_timestamp()+interval '1 minute'
		WHERE id=(SELECT id FROM files WHERE status='DELETING' AND (delete_check_at IS NULL OR delete_check_at<=clock_timestamp())
		          AND (retention_until IS NULL OR retention_until<=clock_timestamp())
		          ORDER BY delete_check_at NULLS FIRST,id LIMIT 1 FOR UPDATE SKIP LOCKED)
		RETURNING id,COALESCE(source_bucket,''),COALESCE(source_key,''),visibility`).Scan(&id, &bucket, &key, &visibility)
	if errors.Is(err, pgx.ErrNoRows) {
		return Deletion{}, false, nil
	}
	if err != nil {
		return Deletion{}, false, err
	}
	return Deletion{id, bucket, key, visibility}, true, nil
}

func (r Repository) DeliveryBuckets(ctx context.Context, id, defaultBucket string) ([]string, error) {
	rows, err := r.DB.Query(ctx, `SELECT $2::text AS bucket
		UNION SELECT object_bucket FROM file_variants WHERE file_id=$1
		UNION SELECT object_bucket FROM delivery_attempts WHERE file_id=$1`, id, defaultBucket)
	if err != nil {
		return nil, err
	}
	buckets, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	return buckets, nil
}

func (r Repository) FinishDelete(ctx context.Context, id string) error {
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	mutated, err := tx.Exec(ctx, `UPDATE files SET status='DELETED',deleted_at=clock_timestamp(),updated_at=clock_timestamp()
		WHERE id=$1 AND status='DELETING'`, id)
	if err != nil || mutated.RowsAffected() == 0 {
		return err
	}
	now := time.Now().UTC()
	if err = outbox.Enqueue(ctx, tx, "media.file.deleted.v1", outbox.Message{FileID: id, Status: "DELETED", Timestamp: &now}, now); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (r Repository) ClaimSweep(ctx context.Context) (Sweep, bool, error) {
	var lease, bucket, prefix string
	var used bool
	err := r.DB.QueryRow(ctx, `
		UPDATE delivery_attempts a SET next_check_at=clock_timestamp()+interval '2 minutes'
		WHERE lease_token=(SELECT d.lease_token FROM delivery_attempts d WHERE d.next_check_at<=clock_timestamp()
		                   AND NOT EXISTS(SELECT 1 FROM media_jobs j WHERE j.lease_token=d.lease_token AND j.status='RUNNING')
		                   ORDER BY d.next_check_at,d.lease_token LIMIT 1 FOR UPDATE SKIP LOCKED)
		RETURNING a.lease_token,a.object_bucket,a.object_prefix,
		          EXISTS(SELECT 1 FROM file_variants v WHERE v.file_id=a.file_id AND starts_with(v.object_key,a.object_prefix))`).
		Scan(&lease, &bucket, &prefix, &used)
	if errors.Is(err, pgx.ErrNoRows) {
		return Sweep{}, false, nil
	}
	if err != nil {
		return Sweep{}, false, err
	}
	return Sweep{lease, bucket, prefix, used}, true, nil
}

func (r Repository) FinishSweep(ctx context.Context, lease string) error {
	_, err := r.DB.Exec(ctx, `DELETE FROM delivery_attempts WHERE lease_token=$1`, lease)
	return err
}
