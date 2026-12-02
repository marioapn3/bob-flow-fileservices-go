package mongostore

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	mediadomain "blob-flow/internal/media/domain"
	"blob-flow/internal/outbox"
	"blob-flow/internal/upload"
	"blob-flow/internal/upload/domain"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func (s *Store) ByKey(ctx context.Context, owner, key string) (upload.Session, error) {
	f, err := retrieveFile(s.files().FindOne(ctx, bson.M{"owner": owner, "initKey": key}))
	return f.session(), err
}
func (s *Store) ByFile(ctx context.Context, owner, id, sessionID string) (upload.Session, error) {
	f, err := retrieveFile(s.files().FindOne(ctx, bson.M{"owner": owner, "_id": strings.ToLower(id), "sessionId": strings.ToLower(sessionID)}))
	return f.session(), err
}

func (s *Store) Create(ctx context.Context, owner, key string, in upload.InitRequest, object upload.Object, id, visibility string, hash []byte) (upload.Session, bool, error) {
	type result struct {
		session upload.Session
		created bool
	}
	owners := s.db.Collection("owners")
	_, err := owners.UpdateOne(ctx, bson.M{"_id": owner}, bson.M{"$setOnInsert": bson.M{"serial": 0}}, options.UpdateOne().SetUpsert(true))
	if err != nil && !mongo.IsDuplicateKeyError(err) {
		return upload.Session{}, false, err
	}
	decision, err := transaction(ctx, s, func(ctx context.Context) (result, error) {
		// Write a shared owner document before counting reservations to serialize concurrent sessions.
		lock, err := owners.UpdateOne(ctx, bson.M{"_id": owner}, bson.M{"$inc": bson.M{"serial": 1}})
		if err != nil {
			return result{}, err
		}
		if lock.MatchedCount != 1 {
			return result{}, errors.New("owner quota record disappeared")
		}
		existing, err := s.ByKey(ctx, owner, key)
		if err == nil {
			return result{session: existing}, nil
		}
		if !errors.Is(err, upload.ErrNotFound) {
			return result{}, err
		}
		now := time.Now().UTC().Truncate(time.Millisecond)
		cursor, err := s.files().Find(ctx, bson.M{"owner": owner, "state": "PENDING", "expiresAt": bson.M{"$gt": now}},
			options.Find().SetLimit(20).SetProjection(bson.M{"expectedSize": 1}))
		if err != nil {
			return result{}, err
		}
		var existingUploads []fileDocument
		if err := cursor.All(ctx, &existingUploads); err != nil {
			return result{}, err
		}
		reserved := object.SizeBytes
		for _, f := range existingUploads {
			reserved += f.ExpectedSize
		}
		if len(existingUploads) >= 20 || reserved > 1<<30 {
			return result{}, upload.ErrQuota
		}
		backlog := s.events().FindOne(ctx, bson.M{"publishedAt": nil, "availableAt": bson.M{"$lte": now.Add(-5 * time.Minute)}},
			options.FindOne().SetProjection(bson.M{"_id": 1})).Err()
		if backlog == nil {
			return result{}, errors.New("outbox backlog admission limit reached")
		}
		if !errors.Is(backlog, mongo.ErrNoDocuments) {
			return result{}, backlog
		}
		f := fileDocument{ID: id, Owner: owner, Purpose: in.Purpose, Visibility: visibility, Status: "PENDING_UPLOAD", State: "PENDING",
			SessionID: object.SessionID, InitKey: key, InitHash: hash, Bucket: object.Bucket, SourceKey: object.Key, ContentType: object.ContentType,
			ExpectedSize: object.SizeBytes, SHA256: object.SHA256, PartSize: object.PartSize, ExpiresAt: now.Add(24 * time.Hour), NextCheckAt: now.Add(time.Minute)}
		_, err = s.files().InsertOne(ctx, f)
		return result{session: f.session(), created: true}, err
	})
	return decision.session, decision.created, err
}

func (s *Store) SetMultipart(ctx context.Context, id, uploadID string) (string, error) {
	req := s.files().FindOneAndUpdate(ctx, bson.M{"sessionId": id, "state": "PENDING", "expiresAt": bson.M{"$gt": time.Now()}},
		mongo.Pipeline{bson.D{{Key: "$set", Value: bson.M{"multipartId": bson.M{"$ifNull": bson.A{"$multipartId", bson.M{"$literal": uploadID}}}}}}},
		options.FindOneAndUpdate().SetReturnDocument(options.After))
	f, err := retrieveFile(req)
	if errors.Is(err, upload.ErrNotFound) {
		return "", upload.ErrConflict
	}
	return f.MultipartID, err
}

func (s *Store) ClaimCompletion(ctx context.Context, id, token string) (bool, error) {
	now := time.Now()
	filter := due("completionLeaseUntil", now)
	filter["sessionId"], filter["state"], filter["expiresAt"] = id, "PENDING", bson.M{"$gt": now}
	result, err := s.files().UpdateOne(ctx, filter, set(bson.M{"completionLease": token, "completionLeaseUntil": now.Add(2 * time.Minute)}))
	return err == nil && result.MatchedCount == 1, err
}

func (s *Store) ReleaseCompletion(ctx context.Context, id, token string) {
	_, _ = s.files().UpdateOne(ctx, bson.M{"sessionId": id, "completionLease": token}, bson.M{"$unset": bson.M{"completionLease": "", "completionLeaseUntil": ""}})
}

func (s *Store) FinishUpload(ctx context.Context, current upload.Session, hash []byte, evidence upload.Evidence, requestID string, accepted, reconciled bool) (bool, error) {
	return transaction(ctx, s, func(ctx context.Context) (bool, error) {
		now := time.Now()
		filter := due("completionLeaseUntil", now)
		if current.Lease != "" {
			filter = bson.M{"completionLease": current.Lease, "completionLeaseUntil": bson.M{"$gt": now}}
		}
		filter["_id"], filter["sessionId"], filter["state"] = current.FileID, current.SessionID, "PENDING"
		if !reconciled {
			filter["expiresAt"] = bson.M{"$gt": now}
		}
		state, status := "REJECTED", "REJECTED"
		if accepted {
			state, status = "COMPLETED", "UPLOADED"
		}
		result, err := s.files().UpdateOne(ctx, filter, bson.M{
			"$set": bson.M{"state": state, "status": status, "completionHash": hash, "reconciled": reconciled,
				"sourceVersion": evidence.Version, "sourceSize": evidence.SizeBytes, "updatedAt": now},
			"$unset": bson.M{"completionLease": "", "completionLeaseUntil": ""},
		})
		if err != nil || result.MatchedCount == 0 {
			return false, err
		}
		if !accepted {
			return true, nil
		}
		job := jobDocument{ID: uuid.NewString(), FileID: current.FileID, Version: evidence.Version, Profile: 1,
			Kind: domain.Kind(current.ContentType), Status: "QUEUED", AvailableAt: now}
		if _, err = s.jobs().InsertOne(ctx, job); err != nil {
			return false, err
		}
		return true, s.enqueue(ctx, "media."+job.Kind+".process.v1", outbox.Message{FileID: job.FileID, JobID: job.ID,
			SourceVersion: job.Version, ProfileVersion: job.Profile, TraceID: requestID}, now)
	})
}

func (s *Store) Abort(ctx context.Context, current upload.Session) (bool, error) {
	now := time.Now()
	filter := due("completionLeaseUntil", now)
	filter["_id"], filter["state"], filter["sessionId"] = current.FileID, "PENDING", current.SessionID
	check := now.Add(7 * time.Minute)
	if grace := current.ExpiresAt.Add(5 * time.Minute); grace.After(check) {
		check = grace
	}
	result, err := s.files().UpdateOne(ctx, filter, bson.M{
		"$set":   bson.M{"state": "ABORTED", "status": "EXPIRED", "nextCheckAt": check, "updatedAt": now},
		"$unset": bson.M{"completionLease": "", "completionLeaseUntil": ""},
	})
	return err == nil && result.MatchedCount == 1, err
}

func (s *Store) Metadata(ctx context.Context, owner string, ids []string) ([]upload.Metadata, error) {
	canonical := make([]string, len(ids))
	for i, id := range ids {
		canonical[i] = strings.ToLower(id)
	}
	cursor, err := s.files().Find(ctx, bson.M{"_id": bson.M{"$in": canonical}, "$or": bson.A{
		bson.M{"owner": owner}, bson.M{"visibility": "public", "status": "READY"},
	}})
	if err != nil {
		return nil, err
	}
	var selected []fileDocument
	if err := cursor.All(ctx, &selected); err != nil {
		return nil, err
	}
	lookup := make(map[string]fileDocument, len(selected))
	for _, f := range selected {
		lookup[f.ID] = f
	}
	results := make([]upload.Metadata, 0, len(selected))
	for _, id := range canonical {
		f, ok := lookup[id]
		if !ok {
			continue
		}
		delete(lookup, id)
		m := upload.Metadata{ID: f.ID, Status: f.Status, Purpose: f.Purpose, Visibility: f.Visibility, Type: domain.Kind(f.ContentType),
			ContentType: f.ContentType, SizeBytes: f.ExpectedSize, Width: f.Width, Height: f.Height, DurationMS: f.DurationMS}
		if f.State == "PENDING" && f.session().Expired {
			m.Status = "EXPIRED"
		}
		if f.SourceSize > 0 {
			m.SizeBytes = f.SourceSize
		}
		if f.Status == "READY" {
			slices.SortFunc(f.Variants, func(a, b mediadomain.Variant) int { return strings.Compare(a.Name, b.Name) })
			for _, v := range f.Variants {
				m.Variants = append(m.Variants, map[string]any{
					"name": v.Name, "width": v.Width, "height": v.Height, "contentType": "image/webp", "sizeBytes": v.Size,
				})
			}
		}
		results = append(results, m)
	}
	return results, nil
}

func (s *Store) ClaimReconciliation(ctx context.Context) (upload.Session, error) {
	now := time.Now()
	filter := due("completionLeaseUntil", now)
	filter["nextCheckAt"] = bson.M{"$lte": now}
	filter["$and"] = bson.A{bson.M{"$or": bson.A{bson.M{"state": "PENDING"}, bson.M{"state": "ABORTED", "cleanupAt": nil}}}}
	f, err := retrieveFile(s.files().FindOneAndUpdate(ctx, filter, set(bson.M{"nextCheckAt": now.Add(2 * time.Minute)}),
		options.FindOneAndUpdate().SetSort(ordered("nextCheckAt"))))
	return f.session(), err
}

func (s *Store) MarkAbortedClean(ctx context.Context, id string) error {
	_, err := s.files().UpdateOne(ctx, bson.M{"sessionId": id, "state": "ABORTED"}, set(bson.M{"cleanupAt": time.Now()}))
	return err
}
