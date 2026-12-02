package access

import (
	"context"
	"strings"
	"time"
	"unicode"

	"blob-flow/internal/upload"

	"github.com/google/uuid"
)

const grantTTL = time.Minute

type Signer interface {
	DeliveryURL(context.Context, string, string, string, string, time.Duration) (string, error)
}

type Service struct {
	Store  Store
	Signer Signer
}

type Grant struct {
	URL              string `json:"url"`
	ExpiresInSeconds int64  `json:"expiresInSeconds,omitempty"`
}

type BindRequest struct {
	OwnerID      string `json:"ownerId"`
	ResourceType string `json:"resourceType"`
	ResourceID   string `json:"resourceId"`
}

func (s Service) Grant(ctx context.Context, id, variant, owner, service, binding, viewer string) (Grant, error) {
	if !validLabel(variant) || (service != "" && (!validLabel(viewer) || uuid.Validate(binding) != nil)) {
		return Grant{}, upload.ErrInvalid
	}
	object, err := s.Store.LookupDelivery(ctx, id, variant, owner, service, binding)
	if err != nil {
		return Grant{}, err
	}
	url, err := s.Signer.DeliveryURL(ctx, object.Bucket, object.Key, object.Version, object.Visibility, grantTTL)
	if err != nil {
		return Grant{}, err
	}
	return Grant{URL: url, ExpiresInSeconds: int64(grantTTL / time.Second)}, nil
}

func (s Service) Bind(ctx context.Context, fileID, service string, in BindRequest) (string, error) {
	if !validLabel(in.OwnerID) || !validLabel(in.ResourceID) ||
		(in.ResourceType != "chat_message" && in.ResourceType != "profile") {
		return "", upload.ErrInvalid
	}
	return s.Store.Bind(ctx, fileID, service, in)
}

func (s Service) Release(ctx context.Context, fileID, service, binding string) error {
	if uuid.Validate(binding) != nil {
		return upload.ErrInvalid
	}
	return s.Store.Release(ctx, fileID, service, binding)
}

func (s Service) Delete(ctx context.Context, fileID, owner string) error {
	return s.Store.Delete(ctx, fileID, owner)
}

func validLabel(value string) bool {
	return len(value) > 0 && len(value) <= 255 && strings.TrimSpace(value) == value && strings.IndexFunc(value, unicode.IsControl) < 0
}

type Object struct{ Bucket, Key, Version, Visibility string }

type Store interface {
	LookupDelivery(context.Context, string, string, string, string, string) (Object, error)
	Bind(context.Context, string, string, BindRequest) (string, error)
	Release(context.Context, string, string, string) error
	Delete(context.Context, string, string) error
}
