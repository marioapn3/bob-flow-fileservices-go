package upload

import (
	"context"
	"errors"
	"time"

	"blob-flow/internal/upload/application"
	"blob-flow/internal/upload/domain"
)

var (
	ErrInvalid    = domain.ErrInvalid
	ErrTooLarge   = domain.ErrTooLarge
	ErrNotFound   = errors.New("file or upload session not found")
	ErrConflict   = errors.New("request conflicts with the upload state or idempotency key")
	ErrExpired    = errors.New("upload session expired")
	ErrIncomplete = application.ErrIncomplete
	ErrEvidence   = domain.ErrEvidence
	ErrQuota      = errors.New("outstanding upload quota exceeded")
)

const (
	maxPartSign = 16
	urlTTL      = 5 * time.Minute
)

type Checksum = domain.Checksum
type InitRequest = domain.InitRequest
type Part = domain.Part

type PartsRequest struct {
	SessionID string `json:"sessionId"`
	Parts     []Part `json:"parts"`
}

type Grant = application.Grant

type Instructions struct {
	Mode string `json:"mode"`
	*Grant
	PartSizeBytes int64 `json:"partSizeBytes,omitempty"`
	PartCount     int   `json:"partCount,omitempty"`
}

type InitResponse struct {
	FileID    string        `json:"fileId"`
	SessionID string        `json:"sessionId"`
	Status    string        `json:"status"`
	ExpiresAt time.Time     `json:"expiresAt"`
	Upload    *Instructions `json:"upload,omitempty"`
}

type PartGrant struct {
	Number int `json:"partNumber"`
	Grant
}

type Result struct {
	FileID    string `json:"fileId"`
	Status    string `json:"status"`
	StatusURL string `json:"statusUrl"`
}

type Metadata struct {
	ID          string           `json:"id"`
	Status      string           `json:"status"`
	Purpose     string           `json:"purpose"`
	Visibility  string           `json:"visibility"`
	Type        string           `json:"type"`
	ContentType string           `json:"contentType"`
	SizeBytes   int64            `json:"sizeBytes"`
	Width       int              `json:"width,omitempty"`
	Height      int              `json:"height,omitempty"`
	DurationMS  int64            `json:"durationMs,omitempty"`
	Variants    []map[string]any `json:"variants,omitempty"`
}

type Object = domain.Object
type Evidence = domain.Evidence
type ObjectStore = application.ObjectStore

type Session struct {
	Object
	FileID, Status, State    string
	ExpiresAt                time.Time
	Expired                  bool
	Reconciled               bool
	Lease                    string
	InitHash, CompletionHash []byte
}

func (s Session) status() string {
	if s.State == "PENDING" && s.Expired {
		return "EXPIRED"
	}
	return s.Status
}

type Store interface {
	ByKey(context.Context, string, string) (Session, error)
	ByFile(context.Context, string, string, string) (Session, error)
	Create(context.Context, string, string, InitRequest, Object, string, string, []byte) (Session, bool, error)
	SetMultipart(context.Context, string, string) (string, error)
	ClaimCompletion(context.Context, string, string) (bool, error)
	ReleaseCompletion(context.Context, string, string)
	FinishUpload(context.Context, Session, []byte, Evidence, string, bool, bool) (bool, error)
	Abort(context.Context, Session) (bool, error)
	Metadata(context.Context, string, []string) ([]Metadata, error)
	ClaimReconciliation(context.Context) (Session, error)
	MarkAbortedClean(context.Context, string) error
}
