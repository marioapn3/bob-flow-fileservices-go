package database

import (
	"context"
	"errors"
	"os"
	"strings"
	"time"

	"blob-flow/internal/access"
	"blob-flow/internal/file"
	"blob-flow/internal/maintenance"
	"blob-flow/internal/media"
	"blob-flow/internal/media/application"
	"blob-flow/internal/outbox"
	"blob-flow/internal/platform/mongostore"
	"blob-flow/internal/upload"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Jobs interface {
	application.Jobs
	RecordAttempt(context.Context, media.Job, string, string) error
	Recover(context.Context) (bool, error)
	Replay(context.Context, string, string) error
}

type Backend struct {
	Upload      upload.Store
	Access      access.Store
	Jobs        Jobs
	Outbox      outbox.Store
	Maintenance maintenance.Store
	Health      file.Store
	Close       func()
}

func Open(ctx context.Context) (Backend, error) {
	uri := os.Getenv("DATABASE_URL")
	switch os.Getenv("DATABASE_DRIVER") {
	case "", "postgres":
		if !strings.HasPrefix(uri, "postgres://") && !strings.HasPrefix(uri, "postgresql://") {
			return Backend{}, errors.New("DATABASE_URL must be a PostgreSQL connection URL")
		}
		cfg, err := pgxpool.ParseConfig(uri)
		if err != nil || cfg.ConnConfig.Database == "" {
			return Backend{}, errors.New("DATABASE_URL must contain a valid PostgreSQL database")
		}
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		if err != nil {
			return Backend{}, errors.New("initialize PostgreSQL pool")
		}
		return Backend{Upload: upload.NewRepository(pool), Access: access.Repository{DB: pool}, Jobs: media.Repository{DB: pool},
			Outbox: outbox.Repository{DB: pool}, Maintenance: maintenance.Repository{DB: pool}, Health: file.NewRepository(pool), Close: pool.Close}, nil
	case "mongodb":
		s, err := openMongo(uri)
		if err != nil {
			return Backend{}, err
		}
		return Backend{Upload: s, Access: s, Jobs: s, Outbox: s, Maintenance: s, Health: s, Close: func() { closeMongo(s) }}, nil
	default:
		return Backend{}, errors.New("DATABASE_DRIVER must be postgres or mongodb")
	}
}

func MigrateMongo(ctx context.Context) error {
	if os.Getenv("DATABASE_DRIVER") != "mongodb" {
		return errors.New("migrate-db requires DATABASE_DRIVER=mongodb")
	}
	s, err := openMongo(os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}
	defer closeMongo(s)
	return s.Migrate(ctx)
}

func openMongo(uri string) (*mongostore.Store, error) {
	name := os.Getenv("MONGODB_DATABASE")
	if !strings.HasPrefix(uri, "mongodb://") && !strings.HasPrefix(uri, "mongodb+srv://") {
		return nil, errors.New("DATABASE_URL must be a MongoDB connection URL")
	}
	if strings.TrimSpace(name) == "" || len(name) > 63 || strings.ContainsAny(name, `/\. "$*<>:|?`) || strings.ContainsRune(name, 0) {
		return nil, errors.New("MONGODB_DATABASE must be a valid MongoDB database name")
	}
	return mongostore.Open(uri, name)
}

func closeMongo(s *mongostore.Store) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = s.Close(ctx)
}
