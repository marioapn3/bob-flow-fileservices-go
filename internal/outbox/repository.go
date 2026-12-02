package outbox

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Repository struct{ DB *pgxpool.Pool }

func Enqueue(ctx context.Context, tx pgx.Tx, key string, message Message, at time.Time) error {
	message.SchemaVersion = 1
	message.EventID = uuid.NewString()
	_, err := tx.Exec(ctx, `INSERT INTO outbox_events(id,aggregate_id,event_type,payload,available_at)
	VALUES ($1,$2,$3,$4,$5)`, message.EventID, message.FileID, key, message, at)
	return err
}

func (r Repository) ClaimEvent(ctx context.Context, token string) (Event, bool, error) {
	var id, key string
	var payload []byte
	var attempts int
	err := r.DB.QueryRow(ctx, `
		UPDATE outbox_events SET lease_token=$1, lease_until=clock_timestamp()+interval '30 seconds', attempts=attempts+1
		WHERE id=(SELECT id FROM outbox_events WHERE published_at IS NULL AND available_at<=clock_timestamp()
		          AND (lease_until IS NULL OR lease_until<=clock_timestamp())
		          ORDER BY available_at,id LIMIT 1 FOR UPDATE SKIP LOCKED)
		RETURNING id,event_type,payload,attempts`, token).Scan(&id, &key, &payload, &attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return Event{}, false, nil
	}
	if err != nil {
		return Event{}, false, err
	}
	return Event{id, key, payload, attempts}, true, nil
}

func (r Repository) RetryEvent(ctx context.Context, id, token string, due time.Time) error {
	_, err := r.DB.Exec(ctx, `UPDATE outbox_events SET lease_token=NULL, lease_until=NULL,available_at=$3 WHERE id=$1 AND lease_token=$2`, id, token, due)
	return err
}

func (r Repository) PublishEvent(ctx context.Context, id, token string) error {
	_, err := r.DB.Exec(ctx, `UPDATE outbox_events SET published_at=clock_timestamp(),lease_until=NULL,lease_token=NULL WHERE id=$1 AND lease_token=$2`, id, token)
	return err
}
