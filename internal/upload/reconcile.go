package upload

import (
	"context"
	"errors"
	"time"

	"blob-flow/internal/upload/domain"
)

type RemoveVersions func(context.Context, string, string, bool) (bool, error)

func (s *Service) Reconcile(ctx context.Context, remove RemoveVersions) (bool, error) {
	current, err := s.repo.ClaimReconciliation(ctx)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if current.State == "ABORTED" {
		if current.UploadID != "" {
			if err := s.objects.AbortMultipart(ctx, current.Object); err != nil {
				return true, err
			}
		}
		clean, err := remove(ctx, current.Bucket, current.Key, true)
		if err != nil || !clean {
			return true, err
		}
		err = s.repo.MarkAbortedClean(ctx, current.SessionID)
		return true, err
	}
	e, err := s.objects.Head(ctx, current.Object, "")
	if errors.Is(err, ErrIncomplete) {
		if current.Expired && time.Since(current.ExpiresAt) >= 5*time.Minute {
			_, err = s.repo.Abort(ctx, current)
			return true, err
		}
		return true, nil
	}
	if err != nil {
		return true, err
	}
	if !e.Versioned() {
		return true, errors.New("storage did not return versioned object evidence")
	}
	_, err = s.repo.FinishUpload(ctx, current, fingerprint(nil), e, "reconciliation", domain.Matches(current.Object, e), true)
	return true, err
}
