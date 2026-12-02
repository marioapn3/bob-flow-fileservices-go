package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"blob-flow/internal/maintenance"
	"blob-flow/internal/outbox"
	"blob-flow/internal/platform/database"
	"blob-flow/internal/platform/rabbitmq"
	"blob-flow/internal/platform/s3store"
	"blob-flow/internal/upload"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if len(os.Args) == 2 && os.Args[1] == "migrate-db" {
		migration, cancel := context.WithTimeout(ctx, 45*time.Second)
		err := database.MigrateMongo(migration)
		cancel()
		if err != nil {
			logger.Error("MongoDB schema initialization failed", "error", err)
			os.Exit(1)
		}
		return
	}
	url := os.Getenv("RABBITMQ_URL")
	if url == "" {
		logger.Error("RABBITMQ_URL is required")
		os.Exit(1)
	}
	if len(os.Args) == 2 && os.Args[1] == "provision" {
		conn, err := rabbitmq.Dial(url)
		if err == nil {
			var ch *amqp.Channel
			ch, err = conn.Channel()
			if err == nil {
				err = rabbitmq.Provision(ch)
			}
			_ = conn.CloseDeadline(time.Now().Add(2 * time.Second))
		}
		if err != nil {
			logger.Error("rabbitmq topology provisioning failed")
			os.Exit(1)
		}
		return
	}
	db, err := database.Open(ctx)
	if err != nil {
		logger.Error("database configuration invalid", "error", err)
		os.Exit(1)
	}
	defer db.Close()
	jobs := db.Jobs
	if len(os.Args) == 4 && os.Args[1] == "replay" {
		if uuid.Validate(os.Args[2]) != nil || len(os.Args[3]) == 0 || len(os.Args[3]) > 255 {
			logger.Error("replay requires a job UUID and operator identity")
			os.Exit(1)
		}
		run, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := jobs.Replay(run, os.Args[2], os.Args[3])
		cancel()
		if err != nil {
			logger.Error("job replay failed")
			os.Exit(1)
		}
		return
	}
	aws, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRetryMaxAttempts(2))
	original, delivery := os.Getenv("S3_ORIGINAL_BUCKET"), os.Getenv("S3_DELIVERY_BUCKET")
	if err != nil || aws.Region == "" || original == "" || delivery == "" {
		logger.Error("storage configuration incomplete")
		os.Exit(1)
	}
	objects := s3store.New(aws, os.Getenv("S3_ENDPOINT"), "")
	uploads := upload.NewService(db.Upload, objects, original)
	cleanup := maintenance.Cleanup{Store: db.Maintenance, DeliveryBucket: delivery, Remove: objects.RemoveVersions}
	storageDone := make(chan struct{})
	go func() {
		defer close(storageDone)
		for ctx.Err() == nil {
			for index, task := range []func(context.Context) (bool, error){
				func(run context.Context) (bool, error) { return uploads.Reconcile(run, objects.RemoveVersions) }, cleanup.Delete, cleanup.Sweep,
			} {
				run, cancel := context.WithTimeout(ctx, 30*time.Second)
				_, err := task(run)
				cancel()
				if err != nil && ctx.Err() == nil {
					logger.Warn("storage maintenance failed", "task", index)
				}
			}
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			run, cancel := context.WithTimeout(ctx, 5*time.Second)
			work, err := jobs.Recover(run)
			cancel()
			if err != nil && ctx.Err() == nil {
				logger.Warn("job lease recovery failed")
			}
			if work && err == nil {
				continue
			}
			select {
			case <-ctx.Done():
			case <-time.After(2 * time.Second):
			}
		}
	}()
	dispatch := outbox.Dispatcher{Store: db.Outbox}
	rabbitmq.Run(ctx, url, logger, func(ch *amqp.Channel) error {
		publisher, err := rabbitmq.NewPublisher(ch)
		if err != nil {
			return err
		}
		for ctx.Err() == nil {
			run, cancel := context.WithTimeout(ctx, 10*time.Second)
			work, err := dispatch.Dispatch(run, publisher)
			cancel()
			if err != nil {
				return err
			}
			if !work {
				select {
				case <-ctx.Done():
				case <-time.After(250 * time.Millisecond):
				}
			}
		}
		return nil
	})
	<-done
	<-storageDone
}
