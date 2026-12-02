package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"blob-flow/internal/access"
	"blob-flow/internal/file"
	"blob-flow/internal/platform/auth"
	"blob-flow/internal/platform/cloudfront"
	"blob-flow/internal/platform/config"
	"blob-flow/internal/platform/database"
	"blob-flow/internal/platform/redislimit"
	"blob-flow/internal/platform/s3store"
	"blob-flow/internal/transport/httpapi"
	"blob-flow/internal/upload"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/redis/go-redis/v9"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, logger); err != nil {
		logger.Error("api stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger) error {
	cfg, err := config.LoadAPI()
	if err != nil {
		return err
	}
	key, err := os.ReadFile(cfg.JWTPublicKeyFile)
	if err != nil {
		return fmt.Errorf("read JWT_PUBLIC_KEY_FILE: %w", err)
	}
	verifier, err := auth.NewVerifier(key, cfg.JWTIssuer, cfg.JWTAudience)
	if err != nil {
		return err
	}
	db, err := database.Open(ctx)
	if err != nil {
		return err
	}
	defer db.Close()

	aws, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRetryMaxAttempts(2))
	if err != nil || aws.Region == "" {
		return errors.New("load AWS configuration with a region")
	}
	objects := s3store.New(aws, cfg.S3Endpoint, cfg.S3PublicEndpoint)
	checkCtx, cancelCheck := context.WithTimeout(ctx, 8*time.Second)
	err = objects.CheckVersioning(checkCtx, cfg.OriginalBucket)
	cancelCheck()
	if err != nil {
		return err
	}
	uploads := upload.NewService(db.Upload, objects, cfg.OriginalBucket)
	uploads.PublicAvatars = os.Getenv("PUBLIC_AVATARS") == "true"
	var signer access.Signer = objects
	if origin := os.Getenv("CLOUDFRONT_ORIGIN"); origin != "" {
		signer, err = cloudfront.New(origin, os.Getenv("CLOUDFRONT_KEY_ID"), os.Getenv("CLOUDFRONT_KEY_FILE"))
		if err != nil {
			return err
		}
	} else if cfg.S3Endpoint == "" {
		return errors.New("CLOUDFRONT_ORIGIN is required with AWS storage")
	}
	var internalAuth httpapi.InternalAuth
	if path := os.Getenv("SERVICE_JWT_KEY_FILE"); path != "" {
		key, err := os.ReadFile(path)
		if err != nil {
			return errors.New("read SERVICE_JWT_KEY_FILE")
		}
		internalAuth.Verifier, err = auth.NewVerifier(key, os.Getenv("SERVICE_JWT_ISSUER"), "blob-flow-internal")
		if err != nil {
			return err
		}
		internalAuth.Subject = os.Getenv("SERVICE_JWT_SUBJECT")
		if internalAuth.Subject == "" {
			return errors.New("SERVICE_JWT_SUBJECT is required")
		}
	}
	fileAccess := &access.Service{Store: db.Access, Signer: signer}
	redisOptions, err := redis.ParseURL(os.Getenv("REDIS_URL"))
	if err != nil {
		return errors.New("REDIS_URL is required")
	}
	redisOptions.ContextTimeoutEnabled = true
	redisOptions.DialTimeout = time.Second
	redisOptions.ReadTimeout = time.Second
	redisOptions.WriteTimeout = time.Second
	redisOptions.MaxRetries = -1
	redisClient := redis.NewClient(redisOptions)
	defer redisClient.Close()
	repo := db.Health
	api, metrics := httpapi.Routers(repo.CheckSchema, verifier, logger, uploads, fileAccess, internalAuth,
		func(ctx context.Context, owner string) (bool, error) {
			return redislimit.Allow(ctx, redisClient, owner)
		}, file.OperationalMetrics(repo))
	servers := []*http.Server{
		newServer(cfg.Addr, api),
		newServer(cfg.MetricsAddr, metrics),
	}
	serverErrors := make(chan error, len(servers))
	for _, server := range servers {
		listener, err := net.Listen("tcp", server.Addr)
		if err != nil {
			for _, server := range servers {
				_ = server.Close()
			}
			return err
		}
		go func() {
			serverErrors <- server.Serve(listener)
		}()
	}
	logger.Info("api listening", "addr", cfg.Addr, "metrics_addr", cfg.MetricsAddr)
	select {
	case err = <-serverErrors:
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, server := range servers {
		if shutdownErr := server.Shutdown(shutdownCtx); shutdownErr != nil {
			err = errors.Join(err, shutdownErr, server.Close())
		}
	}
	return err
}

func newServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
}
