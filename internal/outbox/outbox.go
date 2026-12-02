package outbox

import (
	"context"
	"errors"
	"strings"
	"time"

	"blob-flow/internal/platform/rabbitmq"

	"github.com/google/uuid"
)

type Message struct {
	SchemaVersion  int        `json:"schemaVersion"`
	EventID        string     `json:"eventId"`
	JobID          string     `json:"jobId,omitempty"`
	FileID         string     `json:"fileId"`
	SourceVersion  string     `json:"sourceVersion,omitempty"`
	ProfileVersion int        `json:"profileVersion,omitempty"`
	TraceID        string     `json:"traceId,omitempty"`
	Status         string     `json:"status,omitempty"`
	Timestamp      *time.Time `json:"timestamp,omitempty"`
}

type Event struct {
	ID, Key  string
	Payload  []byte
	Attempts int
}

type Store interface {
	ClaimEvent(context.Context, string) (Event, bool, error)
	RetryEvent(context.Context, string, string, time.Time) error
	PublishEvent(context.Context, string, string) error
}
type Dispatcher struct {
	Store Store
}

func (d Dispatcher) Dispatch(ctx context.Context, p *rabbitmq.Publisher) (bool, error) {
	token := uuid.NewString()
	event, ok, err := d.Store.ClaimEvent(ctx, token)
	if err != nil || !ok {
		return false, err
	}
	id, key, payload, attempts := event.ID, event.Key, event.Payload, event.Attempts
	exchange, routing := rabbitmq.Commands, key
	if strings.HasPrefix(key, "media.file.") {
		exchange = rabbitmq.Events
	}
	if kind, ok := strings.CutPrefix(key, "dead."); ok {
		exchange, routing = rabbitmq.Dead, kind
	}
	publishCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = p.Publish(publishCtx, exchange, routing, id, payload)
	cancel()
	if err != nil {
		delay := time.Duration(min(60, 1<<min(attempts, 6))) * time.Second
		saveErr := d.Store.RetryEvent(ctx, id, token, time.Now().Add(delay))
		return true, errors.Join(err, saveErr)
	}
	return true, d.Store.PublishEvent(ctx, id, token)
}
