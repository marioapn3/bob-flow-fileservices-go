package application

import (
	"context"
	"errors"
	"time"

	"blob-flow/internal/upload/domain"
)

var ErrIncomplete = errors.New("upload object or parts are missing")

type Grant struct {
	Method    string            `json:"method"`
	URL       string            `json:"url"`
	Headers   map[string]string `json:"headers"`
	ExpiresIn int64             `json:"expiresInSeconds"`
}

type EvidenceStore interface {
	CompleteMultipart(context.Context, domain.Object, []domain.Part) (string, error)
	Head(context.Context, domain.Object, string) (domain.Evidence, error)
}

type ObjectStore interface {
	EvidenceStore
	SignPut(context.Context, domain.Object, time.Duration) (Grant, error)
	CreateMultipart(context.Context, domain.Object) (string, error)
	SignPart(context.Context, domain.Object, domain.Part, time.Duration) (Grant, error)
	AbortMultipart(context.Context, domain.Object) error
}

func Inspect(ctx context.Context, store EvidenceStore, object domain.Object, parts []domain.Part) (domain.Evidence, error) {
	evidence, err := store.Head(ctx, object, "")
	if !errors.Is(err, ErrIncomplete) || object.PartSize == 0 || object.UploadID == "" {
		return evidence, err
	}
	version, completeErr := store.CompleteMultipart(ctx, object, parts)
	// HEAD recovers when S3 commits the object before its completion response is lost.
	evidence, err = store.Head(ctx, object, version)
	if errors.Is(err, ErrIncomplete) && completeErr != nil {
		return domain.Evidence{}, completeErr
	}
	return evidence, err
}
