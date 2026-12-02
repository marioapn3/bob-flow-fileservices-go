package application

import (
	"context"
	"time"

	"blob-flow/internal/media/domain"
)

type Jobs interface {
	Claim(context.Context, string, string, string) (domain.Job, bool, error)
	Finish(context.Context, domain.Job, domain.Output, error) error
}

type Processor interface {
	Process(context.Context, domain.Job) (domain.Output, error)
}

func Handle(ctx context.Context, jobs Jobs, processor Processor, id, kind, traceID string) error {
	query, cancel := context.WithTimeout(ctx, 5*time.Second)
	job, claimed, err := jobs.Claim(query, id, kind, traceID)
	cancel()
	if err != nil || !claimed {
		return err
	}
	work, cancel := context.WithTimeout(ctx, 90*time.Second)
	output, processErr := processor.Process(work, job)
	cancel()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	query, cancel = context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return jobs.Finish(query, job, output, processErr)
}
