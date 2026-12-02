package application

import (
	"context"
	"errors"
	"testing"

	"blob-flow/internal/upload/domain"
)

type completedUpload struct {
	headCalls int
}

func (s *completedUpload) Head(context.Context, domain.Object, string) (domain.Evidence, error) {
	s.headCalls++
	if s.headCalls == 1 {
		return domain.Evidence{}, ErrIncomplete
	}
	return domain.Evidence{Version: "pinned"}, nil
}

func (*completedUpload) CompleteMultipart(context.Context, domain.Object, []domain.Part) (string, error) {
	return "", errors.New("S3 response lost")
}

func TestInspectRecoversCommittedMultipart(t *testing.T) {
	store := &completedUpload{}
	evidence, err := Inspect(t.Context(), store, domain.Object{UploadID: "id", PartSize: domain.PartSize}, nil)
	if err != nil || evidence.Version != "pinned" || store.headCalls != 2 {
		t.Fatalf("Inspect recovered %+v after %d HEAD calls (%v)", evidence, store.headCalls, err)
	}
}
