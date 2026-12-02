package integration

import (
	"context"
	"errors"
	"testing"
	"time"

	"blob-flow/internal/media"
	"blob-flow/internal/outbox"
	"blob-flow/internal/platform/rabbitmq"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func localDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	requireIntegration(t)
	if usingMongo() {
		t.Skip("requires PostgreSQL Compose")
	}
	pool, err := pgxpool.New(t.Context(), "postgres://blob_migration:local-migration@127.0.0.1:54329/blob_flow?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func TestPipeline(t *testing.T) {
	pool := localDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	conn, err := rabbitmq.Dial("amqp://local-media:local-media@127.0.0.1:56729/%2Fmedia")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	publisher, err := rabbitmq.NewPublisher(ch)
	if err != nil {
		t.Fatal(err)
	}
	if err := publisher.Publish(ctx, rabbitmq.Commands, "unroutable.test", uuid.NewString(), []byte("{}")); err == nil {
		t.Fatal("unroutable mandatory message was accepted")
	}
	fileID, jobID := uuid.NewString(), uuid.NewString()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, `INSERT INTO files(id,owner_id,purpose,visibility,status,source_bucket,source_key,source_version,source_size)
		VALUES ($1,'pipeline-test','chat_attachment','private','UPLOADED','test-source',$1::uuid::text,'test-version',1)`, fileID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = tx.Exec(ctx, `INSERT INTO upload_sessions(id,file_id,owner_id,init_key,init_hash,content_type,expected_size,expected_sha256,state,completion_hash)
		VALUES(gen_random_uuid(),$1,'pipeline-test',$1::uuid::text,decode(repeat('00',32),'hex'),'image/png',1,'test','COMPLETED',decode(repeat('00',32),'hex'))`, fileID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = tx.Exec(ctx, `INSERT INTO media_jobs(id,file_id,source_version,profile_version,job_type,available_at)
		VALUES($1,$2,'test-version',1,'image',clock_timestamp()+interval '1 hour')`, jobID, fileID)
	if err != nil {
		t.Fatal(err)
	}
	if err := outbox.Enqueue(ctx, tx, "media.image.process.v1", outbox.Message{JobID: jobID, FileID: fileID, SourceVersion: "test-version", ProfileVersion: 1}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ctx, func() bool {
		var published bool
		err := pool.QueryRow(ctx, `SELECT published_at IS NOT NULL FROM outbox_events WHERE aggregate_id=$1`, fileID).Scan(&published)
		return err == nil && published
	})
	repo := media.Repository{DB: pool}
	if _, err := pool.Exec(ctx, `UPDATE media_jobs SET available_at=clock_timestamp() WHERE id=$1`, jobID); err != nil {
		t.Fatal(err)
	}
	job, ok, err := repo.Claim(ctx, jobID, "image", "test")
	if err != nil || !ok {
		t.Fatalf("initial claim %v %v", ok, err)
	}
	if _, ok, err := repo.Claim(ctx, jobID, "image", "test"); err != nil || ok {
		t.Fatal("duplicate got a claim", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE media_jobs SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1`, jobID); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ctx, func() bool {
		var status string
		err := pool.QueryRow(ctx, `SELECT status FROM media_jobs WHERE id=$1`, jobID).Scan(&status)
		return err == nil && status == "RETRY_WAIT"
	})
	if _, err := pool.Exec(ctx, `UPDATE media_jobs SET available_at=clock_timestamp(),attempt=4 WHERE id=$1`, jobID); err != nil {
		t.Fatal(err)
	}
	retry, ok, err := repo.Claim(ctx, jobID, "image", "test")
	if err != nil || !ok || retry.Lease == job.Lease {
		t.Fatal("retry claim failed", err)
	}
	if err := repo.Finish(ctx, job, media.Output{}, media.ErrInvalidMedia); err != nil {
		t.Fatal(err)
	}
	if err := repo.Finish(ctx, retry, media.Output{}, errors.New("transient during fifth attempt")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ctx, func() bool {
		var failed, dlq bool
		err := pool.QueryRow(ctx, `SELECT status='FAILED',
			EXISTS(SELECT 1 FROM outbox_events WHERE aggregate_id=$1 AND event_type='dead.image' AND published_at IS NOT NULL)
			FROM files WHERE id=$1`, fileID).Scan(&failed, &dlq)
		return err == nil && failed && dlq
	})
}

func waitFor(t *testing.T, ctx context.Context, ready func() bool) {
	t.Helper()
	for ctx.Err() == nil {
		if ready() {
			return
		}
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
	t.Fatal("timed out waiting for state")
}
