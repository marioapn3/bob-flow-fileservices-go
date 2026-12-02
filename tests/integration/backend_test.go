package integration

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"blob-flow/internal/upload"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func requireIntegration(t *testing.T) {
	t.Helper()
	if os.Getenv("BLOB_FLOW_INTEGRATION") != "1" {
		t.Skip("requires the Compose stack")
	}
}

func usingMongo() bool { return os.Getenv("BLOB_FLOW_INTEGRATION_DB") == "mongodb" }

const mongoTestURI = "mongodb://127.0.0.1:27029/?directConnection=true&replicaSet=rs0"

func localMongo(t *testing.T) *mongo.Database {
	t.Helper()
	requireIntegration(t)
	if !usingMongo() {
		t.Skip("requires MongoDB Compose overlay")
	}
	client, err := mongo.Connect(options.Client().ApplyURI(mongoTestURI).SetServerSelectionTimeout(2 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = client.Disconnect(ctx)
	})
	return client.Database("blob_flow")
}

func completionCounter(t *testing.T) func(context.Context, string) (int, int, error) {
	t.Helper()
	if usingMongo() {
		db := localMongo(t)
		return func(ctx context.Context, id string) (int, int, error) {
			jobs, err := db.Collection("media_jobs").CountDocuments(ctx, bson.M{"fileId": id})
			if err != nil {
				return 0, 0, err
			}
			commands, err := db.Collection("outbox_events").CountDocuments(ctx, bson.M{"fileId": id,
				"key": bson.M{"$in": bson.A{"media.image.process.v1", "media.video.process.v1"}}})
			return int(jobs), int(commands), err
		}
	}
	pool := localDB(t)
	return func(ctx context.Context, id string) (int, int, error) {
		var jobs, commands int
		err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM media_jobs WHERE file_id=$1),
			(SELECT count(*) FROM outbox_events WHERE aggregate_id=$1 AND event_type LIKE 'media.%.process.v1')`, id).Scan(&jobs, &commands)
		return jobs, commands, err
	}
}

func readMetadata(token, id string) (upload.Metadata, bool) {
	code, body, err := control(token, "GET", "/"+id, "", nil)
	var metadata upload.Metadata
	if err != nil || code != 200 || json.Unmarshal(body, &metadata) != nil {
		return upload.Metadata{}, false
	}
	return metadata, true
}

func publicationChecker(t *testing.T) func(context.Context, string) (bool, error) {
	t.Helper()
	if usingMongo() {
		db := localMongo(t)
		return func(ctx context.Context, id string) (bool, error) {
			var event struct {
				PublishedAt time.Time `bson:"publishedAt"`
			}
			err := db.Collection("outbox_events").FindOne(ctx, bson.M{"fileId": id, "key": "media.image.process.v1"}).Decode(&event)
			return !event.PublishedAt.IsZero(), err
		}
	}
	pool := localDB(t)
	return func(ctx context.Context, id string) (bool, error) {
		var published bool
		err := pool.QueryRow(ctx, `SELECT published_at IS NOT NULL FROM outbox_events
			WHERE aggregate_id=$1 AND event_type='media.image.process.v1'`, id).Scan(&published)
		return published, err
	}
}
