package media

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"

	"blob-flow/internal/media/application"
	"blob-flow/internal/outbox"
	"blob-flow/internal/platform/rabbitmq"
	"github.com/google/uuid"

	amqp "github.com/rabbitmq/amqp091-go"
)

type Processor = application.Processor

func Consume(ctx context.Context, url, kind string, logger *slog.Logger, jobs application.Jobs, processor Processor) {
	rabbitmq.Run(ctx, url, logger, func(ch *amqp.Channel) error {
		if err := ch.Qos(1, 0, false); err != nil {
			return err
		}
		deliveries, err := ch.ConsumeWithContext(ctx, "media."+kind+".q", "", false, false, false, false, nil)
		if err != nil {
			return err
		}
		for {
			select {
			case <-ctx.Done():
				return nil
			case delivery, ok := <-deliveries:
				if !ok {
					return errors.New("delivery channel closed")
				}
				if err := handle(ctx, jobs, processor, kind, delivery); err != nil {
					return err
				}
			}
		}
	})
}

func handle(ctx context.Context, jobs application.Jobs, processor Processor, kind string, d amqp.Delivery) error {
	var msg outbox.Message
	if len(d.Body) > 4096 || json.Unmarshal(d.Body, &msg) != nil || msg.SchemaVersion != 1 || uuid.Validate(msg.JobID) != nil {
		return d.Reject(false)
	}
	if err := application.Handle(ctx, jobs, processor, msg.JobID, kind, msg.TraceID); err != nil {
		return err
	}
	return d.Ack(false)
}
