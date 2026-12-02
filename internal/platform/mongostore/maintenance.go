package mongostore

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"blob-flow/internal/maintenance"
	"blob-flow/internal/media/domain"
	"blob-flow/internal/outbox"
	"blob-flow/internal/upload"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func (s *Store) ClaimDelete(ctx context.Context) (maintenance.Deletion, bool, error) {
	now := time.Now()
	filter := due("deleteCheckAt", now)
	filter["status"] = "DELETING"
	filter["$and"] = bson.A{due("retentionUntil", now)}
	f, err := retrieveFile(s.files().FindOneAndUpdate(ctx, filter, set(bson.M{"deleteCheckAt": now.Add(time.Minute)}),
		options.FindOneAndUpdate().SetSort(ordered("deleteCheckAt"))))
	if errors.Is(err, upload.ErrNotFound) {
		return maintenance.Deletion{}, false, nil
	}
	return maintenance.Deletion{ID: f.ID, Bucket: f.Bucket, Key: f.SourceKey, Visibility: f.Visibility}, err == nil, err
}

func (s *Store) DeliveryBuckets(ctx context.Context, id, defaultBucket string) ([]string, error) {
	f, err := retrieveFile(s.files().FindOne(ctx, bson.M{"_id": id}))
	if err != nil {
		return nil, err
	}
	var buckets []string
	err = s.attempts().Distinct(ctx, "bucket", bson.M{"fileId": id}).Decode(&buckets)
	if err != nil {
		return nil, err
	}
	buckets = append(buckets, defaultBucket)
	for _, v := range f.Variants {
		buckets = append(buckets, v.Bucket)
	}
	slices.Sort(buckets)
	return slices.Compact(buckets), nil
}

func (s *Store) FinishDelete(ctx context.Context, id string) error {
	_, err := transaction(ctx, s, func(ctx context.Context) (bool, error) {
		now := time.Now().UTC()
		filter := due("retentionUntil", now)
		filter["_id"], filter["status"] = id, "DELETING"
		result, err := s.files().UpdateOne(ctx, filter, set(bson.M{"status": "DELETED", "deletedAt": now, "updatedAt": now}))
		if err != nil || result.MatchedCount == 0 {
			return false, err
		}
		return true, s.enqueue(ctx, "media.file.deleted.v1", outbox.Message{FileID: id, Status: "DELETED", Timestamp: &now}, now)
	})
	return err
}

type attemptDocument struct {
	Lease  string `bson:"_id"`
	FileID string `bson:"fileId"`
	Bucket string
	Prefix string
}

func (s *Store) ClaimSweep(ctx context.Context) (maintenance.Sweep, bool, error) {
	work, err := transaction(ctx, s, func(ctx context.Context) (maintenance.Sweep, error) {
		now := time.Now()
		var attempt attemptDocument
		err := s.attempts().FindOneAndUpdate(ctx, bson.M{"nextCheckAt": bson.M{"$lte": now}},
			set(bson.M{"nextCheckAt": now.Add(2 * time.Minute)}), options.FindOneAndUpdate().SetSort(ordered("nextCheckAt"))).Decode(&attempt)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return maintenance.Sweep{}, nil
		}
		if err != nil {
			return maintenance.Sweep{}, err
		}
		err = s.jobs().FindOne(ctx, bson.M{"status": "RUNNING", "leaseToken": attempt.Lease}).Err()
		if err == nil {
			return maintenance.Sweep{}, nil
		}
		if !errors.Is(err, mongo.ErrNoDocuments) {
			return maintenance.Sweep{}, err
		}
		f, err := retrieveFile(s.files().FindOne(ctx, bson.M{"_id": attempt.FileID}))
		if err != nil {
			return maintenance.Sweep{}, err
		}
		used := slices.ContainsFunc(f.Variants, func(v domain.Variant) bool {
			return v.Bucket == attempt.Bucket && strings.HasPrefix(v.Key, attempt.Prefix)
		})
		return maintenance.Sweep{Lease: attempt.Lease, Bucket: attempt.Bucket, Prefix: attempt.Prefix, Used: used}, nil
	})
	return work, err == nil && work.Lease != "", err
}

func (s *Store) FinishSweep(ctx context.Context, lease string) error {
	_, err := s.attempts().DeleteOne(ctx, bson.M{"_id": lease})
	return err
}

func (s *Store) DueAges(ctx context.Context) (map[string]float64, error) {
	now := time.Now()
	ages := map[string]float64{}
	for _, queue := range []struct {
		name       string
		collection *mongo.Collection
		field      string
		filter     bson.M
	}{
		{"outbox", s.events(), "availableAt", bson.M{"publishedAt": nil}},
		{"media", s.jobs(), "availableAt", bson.M{"status": bson.M{"$in": bson.A{"QUEUED", "RETRY_WAIT"}}}},
		{"lease", s.jobs(), "leaseUntil", bson.M{"status": "RUNNING"}},
		{"upload", s.files(), "nextCheckAt", bson.M{"state": "PENDING"}},
		{"deletion", s.files(), "deleteRequestedAt", bson.M{"status": "DELETING"}},
	} {
		var fields bson.M
		err := queue.collection.FindOne(ctx, queue.filter, options.FindOne().SetSort(ordered(queue.field)).
			SetProjection(bson.M{queue.field: 1, "_id": 0})).Decode(&fields)
		if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return nil, err
		}
		ages[queue.name] = 0
		if when, ok := fields[queue.field].(bson.DateTime); ok {
			ages[queue.name] = max(0, now.Sub(when.Time()).Seconds())
		}
	}
	return ages, nil
}
