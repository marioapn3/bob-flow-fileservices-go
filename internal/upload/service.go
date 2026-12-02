package upload

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"blob-flow/internal/upload/application"
	"blob-flow/internal/upload/domain"

	"github.com/google/uuid"
)

type Service struct {
	repo          Store
	objects       ObjectStore
	bucket        string
	PublicAvatars bool
}

func NewService(repo Store, objects ObjectStore, bucket string) *Service {
	return &Service{repo: repo, objects: objects, bucket: bucket}
}

func (s *Service) Init(ctx context.Context, owner, key string, in InitRequest) (InitResponse, bool, error) {
	kind, err := domain.ValidateInit(in)
	if err != nil {
		return InitResponse{}, false, err
	}
	hash := fingerprint(in)
	current, err := s.repo.ByKey(ctx, owner, key)
	created := false
	if errors.Is(err, ErrNotFound) {
		fileID, idErr := uuid.NewV7()
		if idErr != nil {
			return InitResponse{}, false, idErr
		}
		sessionID, idErr := uuid.NewV7()
		if idErr != nil {
			return InitResponse{}, false, idErr
		}
		object := Object{
			Bucket: s.bucket, Key: fmt.Sprintf("%s/%s/%s/original", kind, time.Now().UTC().Format("2006/01/02"), fileID),
			SessionID: sessionID.String(), ContentType: in.ContentType, SHA256: in.Checksum.Value, SizeBytes: in.SizeBytes,
		}
		if in.SizeBytes > domain.SingleLimit {
			object.PartSize = domain.PartSize
		}
		visibility := "private"
		if in.Purpose == "avatar" && s.PublicAvatars {
			visibility = "public"
		}
		current, created, err = s.repo.Create(ctx, owner, key, in, object, fileID.String(), visibility, hash)
	}
	if err != nil {
		return InitResponse{}, false, err
	}
	if !bytes.Equal(current.InitHash, hash) {
		return InitResponse{}, false, ErrConflict
	}
	response := InitResponse{FileID: current.FileID, SessionID: current.SessionID, Status: current.status(), ExpiresAt: current.ExpiresAt}
	if current.State != "PENDING" || current.Expired {
		return response, created, nil
	}
	ttl := grantTTL(current.ExpiresAt)
	if ttl <= 0 {
		response.Status = "EXPIRED"
		return response, created, nil
	}
	if current.PartSize == 0 {
		grant, err := s.objects.SignPut(ctx, current.Object, ttl)
		if err != nil {
			return InitResponse{}, false, err
		}
		response.Upload = &Instructions{Mode: "single", Grant: &grant}
		return response, created, nil
	}
	if current.UploadID == "" {
		if err := s.initMultipart(ctx, current.Object); err != nil {
			return InitResponse{}, false, err
		}
	}
	response.Upload = &Instructions{Mode: "multipart", PartSizeBytes: current.PartSize, PartCount: current.PartCount()}
	return response, created, nil
}

func (s *Service) initMultipart(ctx context.Context, object Object) error {
	id, err := s.objects.CreateMultipart(ctx, object)
	if err != nil {
		return err
	}
	persisted, err := s.repo.SetMultipart(ctx, object.SessionID, id)
	// shortcut: the bucket lifecycle reaps uploads after an ambiguous DB response, add reconciliation for earlier cleanup.
	if errors.Is(err, ErrConflict) || (err == nil && persisted != id) {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		object.UploadID = id
		_ = s.objects.AbortMultipart(cleanupCtx, object)
	}
	return err
}

func (s *Service) SignParts(ctx context.Context, owner, fileID string, in PartsRequest) ([]PartGrant, error) {
	if len(in.Parts) == 0 || len(in.Parts) > maxPartSign {
		return nil, ErrInvalid
	}
	current, err := s.repo.ByFile(ctx, owner, fileID, in.SessionID)
	if err != nil {
		return nil, err
	}
	if current.State != "PENDING" || current.PartSize == 0 || current.UploadID == "" {
		return nil, ErrConflict
	}
	ttl := grantTTL(current.ExpiresAt)
	if current.Expired || ttl <= 0 {
		return nil, ErrExpired
	}
	seen := make(map[int]bool, len(in.Parts))
	for _, part := range in.Parts {
		if part.Number < 1 || part.Number > current.PartCount() || part.ETag != "" || seen[part.Number] || domain.DecodeDigest(part.Checksum) == nil {
			return nil, ErrInvalid
		}
		seen[part.Number] = true
	}
	grants := make([]PartGrant, 0, len(in.Parts))
	for _, part := range in.Parts {
		grant, err := s.objects.SignPart(ctx, current.Object, part, ttl)
		if err != nil {
			return nil, err
		}
		grants = append(grants, PartGrant{Number: part.Number, Grant: grant})
	}
	return grants, nil
}

func (s *Service) Complete(ctx context.Context, owner, fileID, requestID string, in PartsRequest) (Result, bool, error) {
	current, err := s.repo.ByFile(ctx, owner, fileID, in.SessionID)
	if err != nil {
		return Result{}, false, err
	}
	// Normalize an omitted and empty manifest to the same request for a single PUT.
	if len(in.Parts) == 0 {
		in.Parts = nil
	}
	hash := fingerprint(in.Parts)
	if current.State != "PENDING" || current.Expired {
		result, err := completionReplay(current, hash, in.Parts)
		return result, false, err
	}
	if err := domain.ValidateManifest(current.Object, in.Parts); err != nil {
		return Result{}, false, err
	}
	if current.PartSize > 0 {
		current, err = s.claimCompletion(ctx, owner, current)
		if err != nil {
			return Result{}, false, err
		}
		if current.Lease == "" {
			result, err := completionReplay(current, hash, in.Parts)
			return result, false, err
		}
	}
	result, changed, err := s.complete(ctx, current, owner, requestID, hash, in.Parts)
	if current.Lease != "" && ctx.Err() == nil && (err == nil || errors.Is(err, ErrEvidence) || errors.Is(err, ErrIncomplete)) {
		release, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		s.repo.ReleaseCompletion(release, current.SessionID, current.Lease)
	}
	return result, changed, err
}

func (s *Service) claimCompletion(ctx context.Context, owner string, current Session) (Session, error) {
	token := uuid.NewString()
	for current.State == "PENDING" && !current.Expired {
		claimed, err := s.repo.ClaimCompletion(ctx, current.SessionID, token)
		if err != nil {
			return Session{}, err
		}
		if claimed {
			current.Lease = token
			return current, nil
		}
		select {
		case <-ctx.Done():
			return Session{}, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
		current, err = s.repo.ByFile(ctx, owner, current.FileID, current.SessionID)
		if err != nil {
			return Session{}, err
		}
	}
	return current, nil
}

func (s *Service) complete(ctx context.Context, current Session, owner, requestID string, hash []byte, parts []Part) (Result, bool, error) {
	evidence, err := application.Inspect(ctx, s.objects, current.Object, parts)
	if err != nil {
		return Result{}, false, err
	}
	if !evidence.Versioned() {
		return Result{}, false, errors.New("storage did not return versioned object evidence")
	}
	accepted := domain.Matches(current.Object, evidence)
	changed, err := s.repo.FinishUpload(ctx, current, hash, evidence, requestID, accepted, false)
	if err != nil {
		return Result{}, false, err
	}
	if !changed {
		current, err = s.repo.ByFile(ctx, owner, current.FileID, current.SessionID)
		if err != nil {
			return Result{}, false, err
		}
		result, err := completionReplay(current, hash, parts)
		return result, false, err
	}
	if !accepted {
		return Result{}, false, ErrEvidence
	}
	return resultFor(current.FileID, "UPLOADED"), true, nil
}

func (s *Service) Abort(ctx context.Context, owner, fileID, sessionID string) (Result, error) {
	current, err := s.repo.ByFile(ctx, owner, fileID, sessionID)
	if err != nil {
		return Result{}, err
	}
	if current.State == "PENDING" {
		if _, err := s.repo.Abort(ctx, current); err != nil {
			return Result{}, err
		}
		current, err = s.repo.ByFile(ctx, owner, fileID, sessionID)
		if err != nil {
			return Result{}, err
		}
	}
	if current.State != "ABORTED" {
		return Result{}, ErrConflict
	}
	if current.UploadID != "" {
		if err := s.objects.AbortMultipart(ctx, current.Object); err != nil {
			return Result{}, err
		}
	}
	return resultFor(current.FileID, "EXPIRED"), nil
}

func (s *Service) Metadata(ctx context.Context, owner, fileID string) (Metadata, error) {
	files, err := s.repo.Metadata(ctx, owner, []string{fileID})
	if err != nil {
		return Metadata{}, err
	}
	if len(files) == 0 {
		return Metadata{}, ErrNotFound
	}
	return files[0], nil
}

func (s *Service) Batch(ctx context.Context, owner string, ids []string) ([]Metadata, error) {
	if len(ids) == 0 || len(ids) > 100 {
		return nil, ErrInvalid
	}
	for _, id := range ids {
		if len(id) != 36 || uuid.Validate(id) != nil {
			return nil, ErrInvalid
		}
	}
	return s.repo.Metadata(ctx, owner, ids)
}

func completionReplay(s Session, hash []byte, parts []Part) (Result, error) {
	if s.State == "PENDING" && s.Expired {
		return Result{}, ErrExpired
	}
	if s.Reconciled {
		if err := domain.ValidateManifest(s.Object, parts); err != nil {
			return Result{}, ErrConflict
		}
	} else if !bytes.Equal(s.CompletionHash, hash) {
		return Result{}, ErrConflict
	}
	if s.State == "COMPLETED" {
		return resultFor(s.FileID, "UPLOADED"), nil
	}
	return Result{}, ErrEvidence
}

func resultFor(id, status string) Result {
	return Result{FileID: id, Status: status, StatusURL: "/v1/files/" + id}
}

func grantTTL(expires time.Time) time.Duration {
	return min(time.Until(expires).Truncate(time.Second), urlTTL)
}

func fingerprint(value any) []byte {
	data, _ := json.Marshal(value)
	sum := sha256.Sum256(data)
	return sum[:]
}
