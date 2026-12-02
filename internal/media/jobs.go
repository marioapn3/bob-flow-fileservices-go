package media

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"blob-flow/internal/media/domain"
	"blob-flow/internal/outbox"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const LeaseDuration = 2 * time.Minute

var ErrInvalidMedia = domain.ErrInvalidMedia

type Job = domain.Job
type Variant = domain.Variant
type Output = domain.Output

type Repository struct{ DB *pgxpool.Pool }

func (r Repository) RecordAttempt(ctx context.Context, job Job, bucket, prefix string) error {
	result, err := r.DB.Exec(ctx, `INSERT INTO delivery_attempts(lease_token,file_id,object_bucket,object_prefix)
		SELECT lease_token,file_id,$3,$4 FROM media_jobs
		WHERE id=$1 AND lease_token=$2 AND status='RUNNING' AND lease_until>clock_timestamp()
		ON CONFLICT (lease_token) DO UPDATE SET next_check_at=delivery_attempts.next_check_at`, job.ID, job.Lease, bucket, prefix)
	if err != nil {
		return err
	}
	if result.RowsAffected() == 0 {
		return errors.New("attempt lease expired")
	}
	return nil
}

func (r Repository) Replay(ctx context.Context, id, operator string) error {
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var job Job
	err = tx.QueryRow(ctx, `UPDATE media_jobs j SET status='QUEUED',attempt=0,available_at=clock_timestamp(),last_error=NULL
		FROM files f WHERE j.id=$1 AND f.id=j.file_id AND j.status='DEAD' AND f.status='FAILED' AND j.source_version=f.source_version
		RETURNING j.file_id,j.source_version,j.profile_version,j.job_type`, id).Scan(&job.FileID, &job.Version, &job.Profile, &job.Kind)
	if err != nil {
		return err
	}
	result, err := tx.Exec(ctx, `UPDATE files SET status='UPLOADED',updated_at=clock_timestamp() WHERE id=$1 AND status='FAILED'`, job.FileID)
	if err != nil {
		return err
	}
	if result.RowsAffected() == 0 {
		return errors.New("file is no longer eligible")
	}
	if _, err = tx.Exec(ctx, `INSERT INTO job_replays(id,job_id,operator_id) VALUES($1,$2,$3)`, uuid.NewString(), id, operator); err != nil {
		return err
	}
	if err = outbox.Enqueue(ctx, tx, "media."+job.Kind+".process.v1", outbox.Message{JobID: id, FileID: job.FileID,
		SourceVersion: job.Version, ProfileVersion: job.Profile}, time.Now()); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (r Repository) Claim(ctx context.Context, id, kind, traceID string) (Job, bool, error) {
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return Job{}, false, err
	}
	defer tx.Rollback(ctx)
	job := Job{ID: id, Kind: kind, TraceID: traceID, Lease: uuid.NewString()}
	err = tx.QueryRow(ctx, `
		UPDATE media_jobs j SET status='RUNNING',attempt=attempt+1,lease_token=$3,lease_until=clock_timestamp()+($4::int * interval '1 second')
		FROM files f JOIN upload_sessions s ON s.file_id=f.id
		WHERE j.id=$1 AND j.job_type=$2 AND f.id=j.file_id AND j.source_version=f.source_version
		AND f.status IN ('UPLOADED','PROCESSING') AND j.status IN ('QUEUED','RETRY_WAIT') AND j.available_at<=clock_timestamp()
		RETURNING j.file_id,j.source_version,j.profile_version,j.attempt,f.source_bucket,f.source_key,f.source_size,s.content_type,f.visibility,f.purpose
		`, id, kind, job.Lease, int(LeaseDuration/time.Second)).Scan(&job.FileID, &job.Version, &job.Profile, &job.Attempt, &job.Bucket, &job.Key, &job.Size, &job.MIME, &job.Visibility, &job.Purpose)
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, false, nil
	}
	if err != nil {
		return Job{}, false, err
	}
	result, err := tx.Exec(ctx, `UPDATE files SET status='PROCESSING',updated_at=clock_timestamp() WHERE id=$1 AND status IN ('UPLOADED','PROCESSING') AND source_version=$2`, job.FileID, job.Version)
	if err != nil {
		return Job{}, false, err
	}
	if result.RowsAffected() == 0 {
		_, err = tx.Exec(ctx, `UPDATE media_jobs SET status='CANCELLED',lease_token=NULL,lease_until=NULL WHERE id=$1`, id)
		if err != nil {
			return Job{}, false, err
		}
		return Job{}, false, tx.Commit(ctx)
	}
	return job, true, tx.Commit(ctx)
}

func (r Repository) Finish(ctx context.Context, job Job, output Output, processingErr error) error {
	if processingErr == nil && (output.Width <= 0 || output.Height <= 0 || len(output.Variants) == 0) {
		processingErr = errors.New("worker produced an incomplete manifest")
	}
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	err = r.finish(ctx, tx, job, output, processingErr, false)
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (r Repository) Recover(ctx context.Context) (bool, error) {
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	var job Job
	err = tx.QueryRow(ctx, `SELECT id,file_id,source_version,profile_version,job_type,attempt,lease_token
		FROM media_jobs WHERE status='RUNNING' AND lease_until<=clock_timestamp()
		ORDER BY lease_until,id LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&job.ID, &job.FileID, &job.Version, &job.Profile, &job.Kind, &job.Attempt, &job.Lease)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := r.finish(ctx, tx, job, Output{}, errors.New("lease expired"), true); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}

func (r Repository) finish(ctx context.Context, tx pgx.Tx, job Job, output Output, processingErr error, recovery bool) error {
	var found int
	err := tx.QueryRow(ctx, `SELECT 1 FROM media_jobs WHERE id=$1 AND status='RUNNING' AND lease_token=$2
		AND (($3 AND lease_until<=clock_timestamp()) OR (NOT $3 AND lease_until>clock_timestamp())) FOR UPDATE`, job.ID, job.Lease, recovery).Scan(&found)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	err = tx.QueryRow(ctx, `SELECT 1 FROM files WHERE id=$1 AND status='PROCESSING' AND source_version=$2 FOR UPDATE`, job.FileID, job.Version).Scan(&found)
	if errors.Is(err, pgx.ErrNoRows) {
		_, err = tx.Exec(ctx, `UPDATE media_jobs SET status='CANCELLED',lease_token=NULL,lease_until=NULL WHERE id=$1`, job.ID)
		return err
	}
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	business := domain.Decide(job, processingErr, recovery)
	status, fileStatus, key, code := business.JobStatus, business.FileStatus, business.Event, business.Code
	due := now
	if business.RetryDelay > 0 {
		due = now.Add(business.RetryDelay + rand.N(business.RetryDelay/5))
	}
	_, err = tx.Exec(ctx, `UPDATE media_jobs SET status=$2,available_at=$3,lease_token=NULL,lease_until=NULL,last_error=NULLIF($4,'') WHERE id=$1`, job.ID, status, due, code)
	if err != nil {
		return err
	}
	if status == "SUCCEEDED" {
		for _, v := range output.Variants {
			_, err = tx.Exec(ctx, `INSERT INTO file_variants(file_id,source_version,profile_version,variant,object_bucket,object_key,object_version,width,height,size_bytes)
				VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`, job.FileID, job.Version, job.Profile, v.Name, v.Bucket, v.Key, v.Version, v.Width, v.Height, v.Size)
			if err != nil {
				return err
			}
		}
	}
	_, err = tx.Exec(ctx, `UPDATE files SET status=$2,updated_at=clock_timestamp(),width=NULLIF($3,0),height=NULLIF($4,0),duration_ms=NULLIF($5::bigint,0) WHERE id=$1`,
		job.FileID, fileStatus, output.Width, output.Height, output.DurationMS)
	if err != nil {
		return err
	}
	msg := outbox.Message{JobID: job.ID, FileID: job.FileID, SourceVersion: job.Version, ProfileVersion: job.Profile, TraceID: job.TraceID}
	if status != "RETRY_WAIT" {
		msg.Status, msg.Timestamp = fileStatus, &now
	}
	if err = outbox.Enqueue(ctx, tx, key, msg, due); err != nil {
		return err
	}
	if fileStatus == "FAILED" {
		return outbox.Enqueue(ctx, tx, "dead."+job.Kind, msg, now)
	}
	return nil
}
