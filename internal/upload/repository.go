package upload

import (
	"context"
	"errors"

	"blob-flow/internal/upload/domain"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Repository struct {
	db *pgxpool.Pool
}

func NewRepository(db *pgxpool.Pool) *Repository {
	return &Repository{db: db}
}

const selectSession = `
SELECT f.id, f.status, f.source_bucket, f.source_key, s.id, s.state,
       s.content_type, s.expected_size, s.expected_sha256, COALESCE(s.part_size, 0),
       COALESCE(s.multipart_upload_id, ''), s.expires_at, s.expires_at <= statement_timestamp(),
       s.init_hash, s.completion_hash, s.reconciled
FROM upload_sessions s JOIN files f ON f.id = s.file_id
`

func readSession(row pgx.Row) (Session, error) {
	var s Session
	err := row.Scan(&s.FileID, &s.Status, &s.Bucket, &s.Key, &s.SessionID, &s.State,
		&s.ContentType, &s.SizeBytes, &s.SHA256, &s.PartSize, &s.UploadID, &s.ExpiresAt, &s.Expired,
		&s.InitHash, &s.CompletionHash, &s.Reconciled)
	if errors.Is(err, pgx.ErrNoRows) {
		return Session{}, ErrNotFound
	}
	return s, err
}

func (r *Repository) ByKey(ctx context.Context, owner, key string) (Session, error) {
	return readSession(r.db.QueryRow(ctx, selectSession+"WHERE s.owner_id = $1 AND s.init_key = $2", owner, key))
}

func (r *Repository) ByFile(ctx context.Context, owner, fileID, sessionID string) (Session, error) {
	return readSession(r.db.QueryRow(ctx, selectSession+"WHERE s.owner_id = $1 AND s.file_id = $2 AND s.id = $3", owner, fileID, sessionID))
}

func (r *Repository) Create(ctx context.Context, owner, idempotencyKey string, request InitRequest,
	object Object, fileID, visibility string, hash []byte) (Session, bool, error) {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return Session{}, false, err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, owner); err != nil {
		return Session{}, false, err
	}
	existing, err := readSession(tx.QueryRow(ctx, selectSession+"WHERE s.owner_id=$1 AND s.init_key=$2", owner, idempotencyKey))
	if err == nil {
		return existing, false, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return Session{}, false, err
	}
	var active int
	var reserved int64
	err = tx.QueryRow(ctx, `SELECT count(*),COALESCE(sum(expected_size),0)::bigint FROM upload_sessions
		WHERE owner_id=$1 AND state='PENDING' AND expires_at>clock_timestamp()`, owner).Scan(&active, &reserved)
	if err != nil {
		return Session{}, false, err
	}
	if active >= 20 || reserved+object.SizeBytes > 1<<30 {
		return Session{}, false, ErrQuota
	}
	var stalled bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM outbox_events WHERE published_at IS NULL AND available_at<=clock_timestamp()-interval '5 minutes')`).Scan(&stalled)
	if err != nil {
		return Session{}, false, err
	}
	if stalled {
		return Session{}, false, errors.New("outbox backlog admission limit reached")
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO files (id, owner_id, purpose, visibility, source_bucket, source_key)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		fileID, owner, request.Purpose, visibility, object.Bucket, object.Key)
	if err != nil {
		return Session{}, false, err
	}
	result, err := tx.Exec(ctx, `
		INSERT INTO upload_sessions (id, file_id, owner_id, init_key, init_hash,
		                             content_type, expected_size, expected_sha256, part_size)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULLIF($9::bigint, 0))
		ON CONFLICT (owner_id, init_key) DO NOTHING`,
		object.SessionID, fileID, owner, idempotencyKey, hash, object.ContentType, object.SizeBytes, object.SHA256, object.PartSize)
	if err != nil {
		return Session{}, false, err
	}
	created := result.RowsAffected() == 1
	if created {
		err = tx.Commit(ctx)
	} else {
		err = tx.Rollback(ctx)
	}
	if err != nil {
		return Session{}, false, err
	}
	s, err := r.ByKey(ctx, owner, idempotencyKey)
	return s, created, err
}

func (r *Repository) SetMultipart(ctx context.Context, sessionID, uploadID string) (string, error) {
	var persisted string
	err := r.db.QueryRow(ctx, `
		UPDATE upload_sessions SET multipart_upload_id = COALESCE(multipart_upload_id, $2)
		WHERE id = $1 AND state = 'PENDING' AND expires_at > clock_timestamp()
		RETURNING multipart_upload_id`, sessionID, uploadID).Scan(&persisted)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrConflict
	}
	return persisted, err
}

func (r *Repository) ClaimCompletion(ctx context.Context, id, token string) (bool, error) {
	tag, err := r.db.Exec(ctx, `UPDATE upload_sessions SET completion_lease=$2,completion_lease_until=clock_timestamp()+interval '2 minutes'
		WHERE id=$1 AND state='PENDING' AND expires_at>clock_timestamp()
		AND (completion_lease_until IS NULL OR completion_lease_until<=clock_timestamp())`, id, token)
	return tag.RowsAffected() == 1, err
}

func (r *Repository) ReleaseCompletion(ctx context.Context, id, token string) {
	_, _ = r.db.Exec(ctx, `UPDATE upload_sessions SET completion_lease=NULL,completion_lease_until=NULL
		WHERE id=$1 AND completion_lease=$2`, id, token)
}

func (r *Repository) FinishUpload(ctx context.Context, s Session, hash []byte, evidence Evidence, requestID string, accepted, reconciled bool) (bool, error) {
	state, status := "REJECTED", "REJECTED"
	if accepted {
		state, status = "COMPLETED", "UPLOADED"
	}
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	result, err := tx.Exec(ctx, `
		UPDATE upload_sessions SET state = $2, completion_hash = $3, reconciled=$4,
			completion_lease=NULL,completion_lease_until=NULL
		WHERE id = $1 AND state = 'PENDING' AND (expires_at > clock_timestamp() OR $4)
		AND (($5='' AND (completion_lease_until IS NULL OR completion_lease_until<=clock_timestamp()))
		     OR (completion_lease::text=$5 AND completion_lease_until>clock_timestamp()))`, s.SessionID, state, hash, reconciled, s.Lease)
	if err != nil || result.RowsAffected() == 0 {
		return false, err
	}
	_, err = tx.Exec(ctx, `
		UPDATE files SET status = $2, updated_at = statement_timestamp(),
		       source_version = NULLIF($3, ''), source_size = NULLIF($4::bigint, 0)
		WHERE id = $1`, s.FileID, status, evidence.Version, evidence.SizeBytes)
	if err != nil {
		return false, err
	}
	if accepted {
		jobID, err := uuid.NewV7()
		if err != nil {
			return false, err
		}
		eventID, err := uuid.NewV7()
		if err != nil {
			return false, err
		}
		kind := domain.Kind(s.ContentType)
		_, err = tx.Exec(ctx, `
			INSERT INTO media_jobs (id, file_id, source_version, profile_version, job_type)
			VALUES ($1, $2, $3, 1, $4)`, jobID.String(), s.FileID, evidence.Version, kind)
		if err != nil {
			return false, err
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO outbox_events (id, aggregate_id, event_type, payload)
			VALUES ($1, $2, $3, jsonb_build_object('schemaVersion', 1, 'eventId', $1::uuid, 'fileId', $2::uuid,
			        'jobId', $4::uuid, 'sourceVersion', $5::text, 'profileVersion', 1, 'traceId', $6::text))`,
			eventID.String(), s.FileID, "media."+kind+".process.v1", jobID.String(), evidence.Version, requestID)
		if err != nil {
			return false, err
		}
	}
	return true, tx.Commit(ctx)
}

func (r *Repository) Abort(ctx context.Context, s Session) (bool, error) {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	result, err := tx.Exec(ctx, `UPDATE upload_sessions SET state = 'ABORTED',
		completion_lease=NULL,completion_lease_until=NULL,
		next_check_at=greatest(clock_timestamp()+interval '7 minutes',expires_at+interval '5 minutes')
		WHERE id = $1 AND state = 'PENDING' AND (completion_lease_until IS NULL OR completion_lease_until<=clock_timestamp())`, s.SessionID)
	if err != nil || result.RowsAffected() == 0 {
		return false, err
	}
	_, err = tx.Exec(ctx, `UPDATE files SET status = 'EXPIRED', updated_at = statement_timestamp() WHERE id = $1`, s.FileID)
	if err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}

func (r *Repository) Metadata(ctx context.Context, owner string, ids []string) ([]Metadata, error) {
	rows, err := r.db.Query(ctx, `
		SELECT f.id, CASE WHEN s.state = 'PENDING' AND s.expires_at <= statement_timestamp()
		                  THEN 'EXPIRED' ELSE f.status END,
		       f.purpose, f.visibility, COALESCE(s.content_type, ''), COALESCE(f.source_size, s.expected_size, 0),
		       COALESCE(f.width,0),COALESCE(f.height,0),COALESCE(f.duration_ms,0),
		       COALESCE((SELECT jsonb_agg(jsonb_build_object('name',v.variant,'width',v.width,'height',v.height,
		                        'contentType','image/webp','sizeBytes',v.size_bytes) ORDER BY v.variant)
		                 FROM file_variants v WHERE f.status='READY' AND v.file_id=f.id AND v.source_version=f.source_version
		                 AND v.profile_version=(SELECT max(p.profile_version) FROM file_variants p WHERE p.file_id=f.id AND p.source_version=f.source_version)),
		                 '[]'::jsonb)
		FROM files f LEFT JOIN upload_sessions s ON s.file_id = f.id
		WHERE f.id=ANY($2::uuid[]) AND (f.owner_id=$1 OR (f.visibility='public' AND f.status='READY'))
		ORDER BY array_position($2::uuid[],f.id)`, owner, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]Metadata, 0, len(ids))
	for rows.Next() {
		var m Metadata
		err = rows.Scan(&m.ID, &m.Status, &m.Purpose, &m.Visibility, &m.ContentType, &m.SizeBytes, &m.Width, &m.Height, &m.DurationMS, &m.Variants)
		if err != nil {
			return nil, err
		}
		m.Type = domain.Kind(m.ContentType)
		result = append(result, m)
	}
	return result, rows.Err()
}

func (r *Repository) ClaimReconciliation(ctx context.Context) (Session, error) {
	return readSession(r.db.QueryRow(ctx, `
		WITH claimed AS (
			UPDATE upload_sessions SET next_check_at=clock_timestamp()+interval '2 minutes'
			WHERE id=(SELECT id FROM upload_sessions WHERE next_check_at<=clock_timestamp()
			          AND (state='PENDING' OR (state='ABORTED' AND cleanup_at IS NULL))
			          AND (completion_lease_until IS NULL OR completion_lease_until<=clock_timestamp())
			          ORDER BY next_check_at,id LIMIT 1 FOR UPDATE SKIP LOCKED)
			RETURNING id
		)`+selectSession+` WHERE s.id IN (SELECT id FROM claimed)`))
}

func (r *Repository) MarkAbortedClean(ctx context.Context, id string) error {
	_, err := r.db.Exec(ctx, `UPDATE upload_sessions SET cleanup_at=clock_timestamp() WHERE id=$1 AND state='ABORTED'`, id)
	return err
}
