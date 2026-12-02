package mongostore

import (
	"context"
	"errors"
	"time"

	"blob-flow/internal/media/domain"
	"blob-flow/internal/upload"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

type Store struct {
	db *mongo.Database
}

func Open(uri, name string) (*Store, error) {
	client, err := mongo.Connect(options.Client().ApplyURI(uri).
		SetReadPreference(readpref.Primary()).SetReadConcern(readconcern.Majority()).
		SetWriteConcern(writeconcern.Majority()).SetServerSelectionTimeout(5 * time.Second))
	if err != nil {
		return nil, errors.New("invalid MongoDB connection configuration")
	}
	return &Store{db: client.Database(name)}, nil
}

func (s *Store) Close(ctx context.Context) error { return s.db.Client().Disconnect(ctx) }
func (s *Store) files() *mongo.Collection        { return s.db.Collection("files") }
func (s *Store) jobs() *mongo.Collection         { return s.db.Collection("media_jobs") }
func (s *Store) events() *mongo.Collection       { return s.db.Collection("outbox_events") }
func (s *Store) bindings() *mongo.Collection     { return s.db.Collection("file_bindings") }
func (s *Store) attempts() *mongo.Collection     { return s.db.Collection("delivery_attempts") }
func (s *Store) schema() *mongo.Collection       { return s.db.Collection("schema") }

const schemaVersion = 1

func (s *Store) checkTopology(ctx context.Context) error {
	var greeting struct {
		SetName string `bson:"setName"`
		Message string `bson:"msg"`
	}
	if err := s.db.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&greeting); err != nil {
		return err
	}
	if greeting.SetName == "" && greeting.Message != "isdbgrid" {
		return errors.New("MongoDB requires a replica set or sharded cluster for transactions")
	}
	return nil
}

func (s *Store) CheckSchema(ctx context.Context) error {
	if err := s.checkTopology(ctx); err != nil {
		return err
	}
	return s.schema().FindOne(ctx, bson.M{"_id": "blob-flow", "version": bson.M{"$gte": schemaVersion}}).Err()
}

func (s *Store) Migrate(ctx context.Context) error {
	if err := s.checkTopology(ctx); err != nil {
		return err
	}
	if err := s.db.CreateCollection(ctx, "owners"); err != nil {
		var commandError mongo.CommandError
		if !errors.As(err, &commandError) || !commandError.HasErrorCode(48) {
			return err
		}
	}
	for _, table := range []struct {
		collection *mongo.Collection
		indexes    []mongo.IndexModel
	}{
		{s.files(), []mongo.IndexModel{
			unique("owner", "initKey"), unique("sessionId"), unique("sourceKey"),
			index("owner", "state", "expiresAt"), index("state", "nextCheckAt", "_id"),
			index("status", "deleteCheckAt", "_id"), index("status", "deleteRequestedAt"),
		}},
		{s.jobs(), []mongo.IndexModel{
			unique("fileId", "version", "profile", "kind"), index("status", "availableAt", "_id"), index("status", "leaseUntil", "_id"),
			index("leaseToken", "status"),
		}},
		{s.events(), []mongo.IndexModel{index("publishedAt", "availableAt", "_id"), index("fileId", "key")}},
		{s.bindings(), []mongo.IndexModel{unique("fileId", "service", "resourceType", "resourceId")}},
		{s.attempts(), []mongo.IndexModel{index("nextCheckAt", "_id"), index("fileId")}},
		{s.db.Collection("job_replays"), []mongo.IndexModel{index("jobId", "createdAt")}},
	} {
		if _, err := table.collection.Indexes().CreateMany(ctx, table.indexes); err != nil {
			return err
		}
	}
	_, err := s.schema().UpdateOne(ctx, bson.M{"_id": "blob-flow"}, bson.M{"$max": bson.M{"version": schemaVersion}}, options.UpdateOne().SetUpsert(true))
	return err
}

func index(fields ...string) mongo.IndexModel {
	keys := bson.D{}
	for _, field := range fields {
		keys = append(keys, bson.E{Key: field, Value: 1})
	}
	return mongo.IndexModel{Keys: keys}
}

func unique(fields ...string) mongo.IndexModel {
	model := index(fields...)
	model.Options = options.Index().SetUnique(true)
	return model
}

func transaction[T any](ctx context.Context, s *Store, f func(context.Context) (T, error)) (T, error) {
	var zero T
	session, err := s.db.Client().StartSession()
	if err != nil {
		return zero, err
	}
	defer session.EndSession(ctx)
	result, err := session.WithTransaction(ctx, func(ctx context.Context) (any, error) { return f(ctx) },
		options.Transaction().SetReadConcern(readconcern.Snapshot()).SetWriteConcern(writeconcern.Majority()))
	if err != nil {
		return zero, err
	}
	return result.(T), nil
}

type fileDocument struct {
	ID             string `bson:"_id"`
	Owner          string
	Purpose        string
	Visibility     string
	Status         string
	State          string
	SessionID      string `bson:"sessionId"`
	InitKey        string `bson:"initKey"`
	InitHash       []byte `bson:"initHash"`
	CompletionHash []byte `bson:"completionHash,omitempty"`
	Reconciled     bool   `bson:",omitempty"`
	Bucket         string
	SourceKey      string `bson:"sourceKey"`
	SourceVersion  string `bson:"sourceVersion,omitempty"`
	SourceSize     int64  `bson:"sourceSize,omitempty"`
	ContentType    string `bson:"contentType"`
	ExpectedSize   int64  `bson:"expectedSize"`
	SHA256         string
	PartSize       int64            `bson:"partSize,omitempty"`
	MultipartID    string           `bson:"multipartId,omitempty"`
	ExpiresAt      time.Time        `bson:"expiresAt"`
	NextCheckAt    time.Time        `bson:"nextCheckAt"`
	RetentionUntil time.Time        `bson:"retentionUntil,omitempty"`
	Width          int              `bson:",omitempty"`
	Height         int              `bson:",omitempty"`
	DurationMS     int64            `bson:"durationMs,omitempty"`
	Variants       []domain.Variant `bson:",omitempty"`
}

func (f fileDocument) session() upload.Session {
	return upload.Session{
		Object: upload.Object{Bucket: f.Bucket, Key: f.SourceKey, SessionID: f.SessionID, ContentType: f.ContentType,
			SHA256: f.SHA256, UploadID: f.MultipartID, SizeBytes: f.ExpectedSize, PartSize: f.PartSize},
		FileID: f.ID, Status: f.Status, State: f.State, ExpiresAt: f.ExpiresAt, Expired: !time.Now().Before(f.ExpiresAt),
		InitHash: f.InitHash, CompletionHash: f.CompletionHash, Reconciled: f.Reconciled,
	}
}

func retrieveFile(result *mongo.SingleResult) (fileDocument, error) {
	var file fileDocument
	err := result.Decode(&file)
	if errors.Is(err, mongo.ErrNoDocuments) {
		err = upload.ErrNotFound
	}
	return file, err
}

func due(field string, now time.Time) bson.M {
	return bson.M{"$or": bson.A{bson.M{field: nil}, bson.M{field: bson.M{"$lte": now}}}}
}

func set(fields bson.M) bson.M { return bson.M{"$set": fields} }

func ordered(field string) bson.D { return bson.D{{Key: field, Value: 1}, {Key: "_id", Value: 1}} }
