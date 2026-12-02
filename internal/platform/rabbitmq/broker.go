package rabbitmq

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	Commands = "media.commands"
	Events   = "media.events"
	Dead     = "media.dead"
)

func Run(ctx context.Context, url string, logger *slog.Logger, session func(*amqp.Channel) error) {
	for ctx.Err() == nil {
		err := runSession(url, session)
		if err != nil && ctx.Err() == nil {
			logger.Warn("rabbitmq session interrupted")
		}
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
		}
	}
}

func Dial(url string) (*amqp.Connection, error) {
	dial := amqp.DefaultDial(5 * time.Second)
	return amqp.DialConfig(url, amqp.Config{Heartbeat: 10 * time.Second, Dial: func(network, address string) (net.Conn, error) {
		conn, err := dial(network, address)
		if err != nil {
			return nil, err
		}
		return boundedConn{conn}, nil
	}})
}

type boundedConn struct{ net.Conn }

func (c boundedConn) Write(p []byte) (int, error) {
	if err := c.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return 0, err
	}
	return c.Conn.Write(p)
}

func runSession(url string, session func(*amqp.Channel) error) error {
	conn, err := Dial(url)
	if err != nil {
		return err
	}
	defer conn.CloseDeadline(time.Now().Add(2 * time.Second))
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	return session(ch)
}

type Publisher struct {
	channel  *amqp.Channel
	returns  <-chan amqp.Return
	confirms <-chan amqp.Confirmation
}

func NewPublisher(ch *amqp.Channel) (*Publisher, error) {
	if err := ch.Confirm(false); err != nil {
		return nil, err
	}
	return &Publisher{ch, ch.NotifyReturn(make(chan amqp.Return, 1)), ch.NotifyPublish(make(chan amqp.Confirmation, 1))}, nil
}

func (p *Publisher) Publish(ctx context.Context, exchange, key, id string, data []byte) error {
	tag := p.channel.GetNextPublishSeqNo()
	err := p.channel.PublishWithContext(ctx, exchange, key, true, false, amqp.Publishing{
		ContentType: "application/json", DeliveryMode: amqp.Persistent, MessageId: id, Body: data,
	})
	if err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case ack, ok := <-p.confirms:
		if !ok || !ack.Ack || ack.DeliveryTag != tag {
			return errors.New("publish not confirmed")
		}
		// RabbitMQ sends basic.return before the confirm for unroutable mandatory messages.
		select {
		case _, ok := <-p.returns:
			if ok {
				return errors.New("publish returned without a route")
			}
		default:
		}
		return nil
	}
}

func Provision(ch *amqp.Channel) error {
	for name, kind := range map[string]string{Commands: "direct", Events: "topic", Dead: "direct"} {
		if err := ch.ExchangeDeclare(name, kind, true, false, false, false, nil); err != nil {
			return err
		}
	}
	for _, kind := range []string{"image", "video"} {
		dlq := "media." + kind + ".dlq"
		if _, err := ch.QueueDeclare(dlq, true, false, false, false, nil); err != nil {
			return err
		}
		if err := ch.QueueBind(dlq, kind, Dead, false, nil); err != nil {
			return err
		}
		queue := "media." + kind + ".q"
		args := amqp.Table{"x-queue-type": "quorum", "x-dead-letter-exchange": Dead,
			"x-dead-letter-routing-key": kind, "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish"}
		if _, err := ch.QueueDeclare(queue, true, false, false, false, args); err != nil {
			return err
		}
		if err := ch.QueueBind(queue, "media."+kind+".process.v1", Commands, false, nil); err != nil {
			return err
		}
	}
	if _, err := ch.QueueDeclare("media.core.q", true, false, false, false, nil); err != nil {
		return err
	}
	return ch.QueueBind("media.core.q", "media.file.*.v1", Events, false, nil)
}
