package mongostore

import (
	"context"
	"errors"
	"math/rand/v2"
	"strings"
	"time"

	"blob-flow/internal/media"
	"blob-flow/internal/media/domain"
	"blob-flow/internal/outbox"
	"blob-flow/internal/upload"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type jobDocument struct {
	ID          string `bson:"_id"`
	FileID      string `bson:"fileId"`
	Version     string
	Profile     int
	Kind        string
	Status      string
	AvailableAt time.Time `bson:"availableAt"`
	LeaseToken  string    `bson:"leaseToken,omitempty"`
	Attempt     int
}

func (j jobDocument) job() domain.Job {
	return domain.Job{ID: j.ID, FileID: j.FileID, Kind: j.Kind, Version: j.Version, Lease: j.LeaseToken, Profile: j.Profile, Attempt: j.Attempt}
}

func (s *Store) Claim(ctx context.Context, id, kind, trace string) (domain.Job, bool, error) {
	job, err := transaction(ctx, s, func(ctx context.Context) (domain.Job, error) {
		var current jobDocument
		now := time.Now()
		err := s.jobs().FindOneAndUpdate(ctx, bson.M{"_id": strings.ToLower(id), "kind": kind,
			"status": bson.M{"$in": bson.A{"QUEUED", "RETRY_WAIT"}}, "availableAt": bson.M{"$lte": now}},
			bson.M{"$set": bson.M{"status": "RUNNING", "leaseToken": uuid.NewString(), "leaseUntil": now.Add(media.LeaseDuration)},
				"$inc": bson.M{"attempt": 1}}, options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&current)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return domain.Job{}, nil
		}
		if err != nil {
			return domain.Job{}, err
		}
		f, err := retrieveFile(s.files().FindOneAndUpdate(ctx, bson.M{"_id": current.FileID, "sourceVersion": current.Version,
			"status": bson.M{"$in": bson.A{"UPLOADED", "PROCESSING"}}}, set(bson.M{"status": "PROCESSING", "updatedAt": now})))
		if errors.Is(err, upload.ErrNotFound) {
			return domain.Job{}, s.updateJob(ctx, bson.M{"_id": current.ID}, bson.M{"status": "CANCELLED"})
		}
		if err != nil {
			return domain.Job{}, err
		}
		job := current.job()
		job.Bucket, job.Key, job.Size, job.MIME, job.Visibility, job.Purpose, job.TraceID =
			f.Bucket, f.SourceKey, f.SourceSize, f.ContentType, f.Visibility, f.Purpose, trace
		return job, nil
	})
	return job, err == nil && job.ID != "", err
}

func (s *Store) RecordAttempt(ctx context.Context, job domain.Job, bucket, prefix string) error {
	now := time.Now()
	err := s.jobs().FindOne(ctx, bson.M{"_id": job.ID, "status": "RUNNING", "leaseToken": job.Lease, "leaseUntil": bson.M{"$gt": now}}).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return errors.New("attempt lease expired")
	}
	if err != nil {
		return err
	}
	_, err = s.attempts().UpdateOne(ctx, bson.M{"_id": job.Lease}, bson.M{"$setOnInsert": bson.M{
		"fileId": job.FileID, "bucket": bucket, "prefix": prefix, "nextCheckAt": now.Add(10 * time.Minute),
	}}, options.UpdateOne().SetUpsert(true))
	return err
}

func (s *Store) Finish(ctx context.Context, job domain.Job, output domain.Output, processingErr error) error {
	if processingErr == nil && (output.Width <= 0 || output.Height <= 0 || len(output.Variants) == 0) {
		processingErr = errors.New("worker produced an incomplete manifest")
	}
	_, err := transaction(ctx, s, func(ctx context.Context) (bool, error) {
		return s.finishJob(ctx, job, output, processingErr, false)
	})
	return err
}

func (s *Store) Recover(ctx context.Context) (bool, error) {
	return transaction(ctx, s, func(ctx context.Context) (bool, error) {
		var expired jobDocument
		err := s.jobs().FindOne(ctx, bson.M{"status": "RUNNING", "leaseUntil": bson.M{"$lte": time.Now()}},
			options.FindOne().SetSort(ordered("leaseUntil"))).Decode(&expired)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return s.finishJob(ctx, expired.job(), domain.Output{}, errors.New("lease expired"), true)
	})
}

func (s *Store) finishJob(ctx context.Context, job domain.Job, output domain.Output, processingErr error, recovery bool) (bool, error) {
	now := time.Now()
	operator := "$gt"
	if recovery {
		operator = "$lte"
	}
	filter := bson.M{"_id": job.ID, "status": "RUNNING", "leaseToken": job.Lease, "leaseUntil": bson.M{operator: now}}
	err := s.jobs().FindOne(ctx, filter, options.FindOne().SetProjection(bson.M{"_id": 1})).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	business := domain.Decide(job, processingErr, recovery)
	dueAt := now
	if business.RetryDelay > 0 {
		dueAt = now.Add(business.RetryDelay + rand.N(business.RetryDelay/5))
	}
	fields := bson.M{"status": business.FileStatus, "updatedAt": now, "width": output.Width, "height": output.Height, "durationMs": output.DurationMS}
	if business.JobStatus == "SUCCEEDED" {
		fields["variants"] = output.Variants
	}
	file, err := s.files().UpdateOne(ctx, bson.M{"_id": job.FileID, "sourceVersion": job.Version, "status": "PROCESSING"}, set(fields))
	if err != nil {
		return false, err
	}
	if file.MatchedCount == 0 {
		return true, s.updateJob(ctx, filter, bson.M{"status": "CANCELLED"})
	}
	if err = s.updateJob(ctx, filter, bson.M{"status": business.JobStatus, "availableAt": dueAt, "lastError": business.Code}); err != nil {
		return false, err
	}
	msg := outbox.Message{JobID: job.ID, FileID: job.FileID, SourceVersion: job.Version, ProfileVersion: job.Profile, TraceID: job.TraceID}
	if business.JobStatus != "RETRY_WAIT" {
		msg.Status, msg.Timestamp = business.FileStatus, &now
	}
	if err = s.enqueue(ctx, business.Event, msg, dueAt); err != nil {
		return false, err
	}
	if business.FileStatus == "FAILED" {
		return true, s.enqueue(ctx, "dead."+job.Kind, msg, now)
	}
	return true, nil
}

func (s *Store) updateJob(ctx context.Context, filter, fields bson.M) error {
	result, err := s.jobs().UpdateOne(ctx, filter, bson.M{"$set": fields, "$unset": bson.M{"leaseToken": "", "leaseUntil": ""}})
	if err == nil && result.MatchedCount == 0 {
		return errors.New("job lease or status changed")
	}
	return err
}

func (s *Store) Replay(ctx context.Context, id, operator string) error {
	_, err := transaction(ctx, s, func(ctx context.Context) (bool, error) {
		var job jobDocument
		err := s.jobs().FindOne(ctx, bson.M{"_id": strings.ToLower(id), "status": "DEAD"}).Decode(&job)
		if err != nil {
			return false, err
		}
		now := time.Now()
		file, err := s.files().UpdateOne(ctx, bson.M{"_id": job.FileID, "status": "FAILED", "sourceVersion": job.Version},
			set(bson.M{"status": "UPLOADED", "updatedAt": now}))
		if err != nil {
			return false, err
		}
		if file.MatchedCount == 0 {
			return false, errors.New("file is no longer eligible")
		}
		if err := s.updateJob(ctx, bson.M{"_id": job.ID, "status": "DEAD"}, bson.M{
			"status": "QUEUED", "attempt": 0, "availableAt": now, "lastError": "",
		}); err != nil {
			return false, err
		}
		if _, err := s.db.Collection("job_replays").InsertOne(ctx, bson.M{
			"_id": uuid.NewString(), "jobId": job.ID, "operatorId": operator, "createdAt": now,
		}); err != nil {
			return false, err
		}
		return true, s.enqueue(ctx, "media."+job.Kind+".process.v1", outbox.Message{JobID: job.ID, FileID: job.FileID,
			SourceVersion: job.Version, ProfileVersion: job.Profile}, now)
	})
	return err
}
