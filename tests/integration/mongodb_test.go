package integration

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"blob-flow/internal/media"
	"blob-flow/internal/outbox"
	"blob-flow/internal/platform/mongostore"
	"blob-flow/internal/upload"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoCompletionRollback(t *testing.T) {
	db := localMongo(t)
	token := tokenFor(t)
	data := pngFixture(t)
	pending := startMongoUpload(t, token, data)
	put(t, *pending.Upload.Grant, data, 200)
	changeValidator := func(ctx context.Context, rule bson.M) error {
		return db.RunCommand(ctx, bson.D{{Key: "collMod", Value: "outbox_events"}, {Key: "validator", Value: rule}}).Err()
	}
	if err := changeValidator(t.Context(), bson.M{"fileId": bson.M{"$ne": pending.FileID}}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := changeValidator(ctx, bson.M{}); err != nil {
			t.Error(err)
		}
	})
	path := "/" + pending.FileID + "/complete"
	request := upload.PartsRequest{SessionID: pending.SessionID}
	code, _, err := control(token, "POST", path, "commit-test", request)
	if err != nil || code != 503 {
		t.Fatalf("injected event failure returned %d (%v)", code, err)
	}
	file, ok := readMetadata(token, pending.FileID)
	if !ok || file.Status != "PENDING_UPLOAD" {
		t.Fatal("file committed without event")
	}
	count := completionCounter(t)
	jobs, commands, err := count(t.Context(), pending.FileID)
	if err != nil || jobs != 0 || commands != 0 {
		t.Fatalf("partial MongoDB completion: %d jobs, %d commands (%v)", jobs, commands, err)
	}
	if err := changeValidator(t.Context(), bson.M{}); err != nil {
		t.Fatal(err)
	}
	code, _, err = control(token, "POST", path, "commit-test", request)
	if err != nil || code != 202 {
		t.Fatalf("completion after rollback returned %d (%v)", code, err)
	}

	var saved struct {
		Version string `bson:"sourceVersion"`
	}
	if err := db.Collection("files").FindOne(t.Context(), bson.M{"_id": pending.FileID}).Decode(&saved); err != nil {
		t.Fatal(err)
	}
	var job struct {
		ID      string `bson:"_id"`
		Version string
	}
	if err := db.Collection("media_jobs").FindOne(t.Context(), bson.M{"fileId": pending.FileID}).Decode(&job); err != nil {
		t.Fatal(err)
	}
	var event struct {
		ID      string `bson:"_id"`
		Payload []byte
	}
	if err := db.Collection("outbox_events").FindOne(t.Context(), bson.M{"fileId": pending.FileID, "key": "media.image.process.v1"}).Decode(&event); err != nil {
		t.Fatal(err)
	}
	var message outbox.Message
	if err := json.Unmarshal(event.Payload, &message); err != nil {
		t.Fatal(err)
	}
	if saved.Version == "" || saved.Version != job.Version || message.SourceVersion != saved.Version || message.JobID != job.ID || message.EventID != event.ID {
		t.Fatal("source version or event identity differed across transaction records")
	}
}

func TestMongoMaintenance(t *testing.T) {
	db := localMongo(t)
	token := tokenFor(t)
	data := pngFixture(t)
	pending := startMongoUpload(t, token, data)
	put(t, *pending.Upload.Grant, data, 200)
	files := db.Collection("files")
	_, err := files.UpdateByID(t.Context(), pending.FileID, bson.M{"$set": bson.M{"nextCheckAt": time.Now()}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	waitFor(t, ctx, func() bool {
		m, ok := readMetadata(token, pending.FileID)
		return ok && m.Status == "READY"
	})
	var current struct {
		Reconciled bool
		SourceKey  string `bson:"sourceKey"`
	}
	if err := files.FindOne(ctx, bson.M{"_id": pending.FileID}).Decode(&current); err != nil || !current.Reconciled {
		t.Fatal("callback recovery did not use the MongoDB reconciliation path", err)
	}
	code, _, err := control(token, "POST", "/"+pending.FileID+"/complete", "reconciled", upload.PartsRequest{SessionID: pending.SessionID})
	if err != nil || code != 200 {
		t.Fatalf("MongoDB reconciled completion returned %d (%v)", code, err)
	}
	code, _, err = control(token, "DELETE", "/"+pending.FileID, "delete", nil)
	if err != nil || code != 202 {
		t.Fatalf("delete returned %d (%v)", code, err)
	}
	waitFor(t, ctx, func() bool {
		m, ok := readMetadata(token, pending.FileID)
		return ok && m.Status == "DELETED"
	})
	if countStorageVersions(t, ctx, "blob-flow-original", current.SourceKey) != 0 ||
		countStorageVersions(t, ctx, "blob-flow-delivery", "private/"+pending.FileID+"/") != 0 {
		t.Fatal("deleted MongoDB file still has S3 versions")
	}
}

func TestMongoJobLeases(t *testing.T) {
	db := localMongo(t)
	repo, err := mongostore.Open(mongoTestURI, "blob_flow")
	if err != nil {
		t.Fatal(err)
	}
	defer repo.Close(t.Context())
	ctx, cancel := context.WithTimeout(t.Context(), 18*time.Second)
	defer cancel()
	id, jobID := uuid.NewString(), uuid.NewString()
	if _, err := db.Collection("files").InsertOne(ctx, bson.M{"_id": id, "owner": "mongo-lease-fixture", "initKey": id, "sessionId": uuid.NewString(),
		"sourceKey": id, "bucket": "test", "sourceSize": 1, "sourceVersion": "version", "status": "UPLOADED", "state": "COMPLETED",
		"contentType": "image/png", "purpose": "chat_attachment", "visibility": "private"}); err != nil {
		t.Fatal(err)
	}
	jobs := db.Collection("media_jobs")
	if _, err := jobs.InsertOne(ctx, bson.M{"_id": jobID, "fileId": id, "version": "version", "profile": 1, "kind": "image",
		"status": "QUEUED", "attempt": 0, "availableAt": time.Now()}); err != nil {
		t.Fatal(err)
	}
	old, ok, err := repo.Claim(ctx, jobID, "image", "test")
	if err != nil || !ok {
		t.Fatal("initial MongoDB job claim failed", err)
	}
	if _, ok, err := repo.Claim(ctx, jobID, "image", "test"); err != nil || ok {
		t.Fatal("duplicate got lease", err)
	}
	if _, err := jobs.UpdateByID(ctx, jobID, bson.M{"$set": bson.M{"leaseUntil": time.Now().Add(-time.Second)}}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ctx, func() bool {
		return jobs.FindOne(ctx, bson.M{"_id": jobID, "status": "RETRY_WAIT"}).Err() == nil
	})
	if _, err := jobs.UpdateByID(ctx, jobID, bson.M{"$set": bson.M{"availableAt": time.Now(), "attempt": 4}}); err != nil {
		t.Fatal(err)
	}
	retry, ok, err := repo.Claim(ctx, jobID, "image", "test")
	if err != nil || !ok || retry.Lease == old.Lease {
		t.Fatal("retry claim failed", err)
	}
	if err := repo.Finish(ctx, old, media.Output{}, media.ErrInvalidMedia); err != nil {
		t.Fatal(err)
	}
	if err := repo.Finish(ctx, retry, media.Output{}, errors.New("fifth attempt")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ctx, func() bool {
		return db.Collection("files").FindOne(ctx, bson.M{"_id": id, "status": "FAILED"}).Err() == nil &&
			db.Collection("outbox_events").FindOne(ctx, bson.M{"fileId": id, "key": "dead.image", "publishedAt": bson.M{"$ne": nil}}).Err() == nil
	})
	if err := repo.Replay(ctx, jobID, "mongo-integration"); err != nil {
		t.Fatal(err)
	}
	if err := db.Collection("job_replays").FindOne(ctx, bson.M{"jobId": jobID, "operatorId": "mongo-integration"}).Err(); err != nil {
		t.Fatal(err)
	}
}

func startMongoUpload(t *testing.T, token string, data []byte) upload.InitResponse {
	t.Helper()
	code, body, err := control(token, "POST", "/uploads", uuid.NewString(), initPayload("image/png", data, sha(data)))
	var session upload.InitResponse
	if err != nil || code != 201 || json.Unmarshal(body, &session) != nil || session.Upload == nil {
		t.Fatalf("MongoDB upload init returned %d (%v): %s", code, err, body)
	}
	return session
}
