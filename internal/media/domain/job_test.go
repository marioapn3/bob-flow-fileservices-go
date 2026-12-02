package domain

import (
	"errors"
	"testing"
	"time"
)

func TestDecide(t *testing.T) {
	transient := errors.New("dependency failed")
	for _, tc := range []struct {
		attempt              int
		err                  error
		recovery             bool
		status, file, reason string
		delay                time.Duration
	}{
		{1, nil, false, "SUCCEEDED", "READY", "", 0},
		{1, ErrInvalidMedia, false, "DEAD", "REJECTED", "invalid_media", 0},
		{1, transient, false, "RETRY_WAIT", "PROCESSING", "dependency_unavailable", 10 * time.Second},
		{4, transient, true, "RETRY_WAIT", "PROCESSING", "lease_expired", 15 * time.Minute},
		{5, transient, false, "DEAD", "FAILED", "retry_exhausted", 0},
	} {
		out := Decide(Job{Kind: "image", Attempt: tc.attempt}, tc.err, tc.recovery)
		if out.JobStatus != tc.status || out.FileStatus != tc.file || out.Code != tc.reason || out.RetryDelay != tc.delay {
			t.Errorf("attempt %d got %+v", tc.attempt, out)
		}
	}
}
