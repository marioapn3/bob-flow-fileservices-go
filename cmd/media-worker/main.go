package main

import (
	"context"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"time"

	"blob-flow/internal/media"
	"blob-flow/internal/platform/database"
	"blob-flow/internal/platform/mediaengine"
	"blob-flow/internal/platform/s3store"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	kind := os.Getenv("MEDIA_KIND")
	url, bucket := os.Getenv("RABBITMQ_URL"), os.Getenv("S3_DELIVERY_BUCKET")
	if (kind != "image" && kind != "video") || url == "" || bucket == "" {
		logger.Error("worker configuration incomplete")
		os.Exit(1)
	}
	binaries := []string{"vipsheader", "vipsthumbnail"}
	if kind == "video" {
		binaries = append(binaries, "ffmpeg", "ffprobe")
	}
	for _, bin := range binaries {
		if _, err := exec.LookPath(bin); err != nil {
			logger.Error("media tool unavailable", "tool", bin)
			os.Exit(1)
		}
	}
	db, err := database.Open(ctx)
	if err != nil {
		logger.Error("database configuration invalid")
		os.Exit(1)
	}
	defer db.Close()
	cfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRetryMaxAttempts(2))
	if err != nil || cfg.Region == "" {
		logger.Error("AWS configuration invalid")
		os.Exit(1)
	}
	objects := s3store.New(cfg, os.Getenv("S3_ENDPOINT"), "")
	check, cancel := context.WithTimeout(ctx, 8*time.Second)
	err = objects.CheckVersioning(check, bucket)
	cancel()
	if err != nil {
		logger.Error("delivery bucket requires versioning")
		os.Exit(1)
	}
	jobs := db.Jobs
	media.Consume(ctx, url, kind, logger, jobs, mediaengine.Engine{Objects: objects, DeliveryBucket: bucket, RecordAttempt: jobs.RecordAttempt})
}
