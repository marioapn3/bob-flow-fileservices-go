package domain

import (
	"errors"
	"time"
)

var ErrInvalidMedia = errors.New("invalid media")

type Job struct {
	ID, FileID, Kind, Version, Lease                string
	Bucket, Key, MIME, Visibility, Purpose, TraceID string
	Size                                            int64
	Profile, Attempt                                int
}

type Variant struct {
	Name, Bucket, Key, Version string
	Width, Height              int
	Size                       int64
}

type Output struct {
	Width, Height int
	DurationMS    int64
	Variants      []Variant
}

type Decision struct {
	JobStatus, FileStatus, Event, Code string
	RetryDelay                         time.Duration
}

func Decide(job Job, err error, recovery bool) Decision {
	switch {
	case err == nil:
		return Decision{JobStatus: "SUCCEEDED", FileStatus: "READY", Event: "media.file.ready.v1"}
	case errors.Is(err, ErrInvalidMedia):
		return Decision{JobStatus: "DEAD", FileStatus: "REJECTED", Event: "media.file.failed.v1", Code: "invalid_media"}
	case job.Attempt >= 5:
		return Decision{JobStatus: "DEAD", FileStatus: "FAILED", Event: "media.file.failed.v1", Code: "retry_exhausted"}
	}
	code := "dependency_unavailable"
	if recovery {
		code = "lease_expired"
	}
	delay := []time.Duration{10 * time.Second, time.Minute, 5 * time.Minute, 15 * time.Minute}[min(max(job.Attempt, 1), 4)-1]
	return Decision{JobStatus: "RETRY_WAIT", FileStatus: "PROCESSING", Event: "media." + job.Kind + ".process.v1", Code: code, RetryDelay: delay}
}
