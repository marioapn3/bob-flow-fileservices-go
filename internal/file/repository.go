package file

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Repository struct {
	db *pgxpool.Pool
}

func NewRepository(db *pgxpool.Pool) *Repository {
	return &Repository{db: db}
}

func (r *Repository) CheckSchema(ctx context.Context) error {
	_, err := r.db.Exec(ctx, "SELECT f.source_version, f.retention_until, s.next_check_at, s.completion_lease_until FROM files f, upload_sessions s, media_jobs, outbox_events, file_variants, file_bindings LIMIT 0")
	return err
}

type Store interface {
	CheckSchema(context.Context) error
	DueAges(context.Context) (map[string]float64, error)
}

func (r *Repository) DueAges(ctx context.Context) (map[string]float64, error) {
	rows, err := r.db.Query(ctx, `
		SELECT category,GREATEST(0,COALESCE(EXTRACT(epoch FROM (clock_timestamp()-due)),0))::float8
		FROM (VALUES
		 ('outbox',(SELECT available_at FROM outbox_events WHERE published_at IS NULL ORDER BY available_at,id LIMIT 1)),
		 ('media',(SELECT available_at FROM media_jobs WHERE status IN ('QUEUED','RETRY_WAIT') ORDER BY available_at,id LIMIT 1)),
		 ('lease',(SELECT lease_until FROM media_jobs WHERE status='RUNNING' ORDER BY lease_until,id LIMIT 1)),
		 ('upload',(SELECT next_check_at FROM upload_sessions WHERE state='PENDING' ORDER BY next_check_at,id LIMIT 1)),
		 ('deletion',(SELECT delete_requested_at FROM files WHERE status='DELETING' ORDER BY delete_requested_at,id LIMIT 1))
		) t(category,due)`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ages := map[string]float64{}
	for rows.Next() {
		var category string
		var seconds float64
		if err := rows.Scan(&category, &seconds); err != nil {
			return nil, err
		}
		ages[category] = seconds
	}
	return ages, rows.Err()
}
