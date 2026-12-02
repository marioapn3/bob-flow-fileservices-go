package mongostore

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"blob-flow/internal/outbox"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type eventDocument struct {
	ID          string `bson:"_id"`
	FileID      string `bson:"fileId"`
	Key         string
	Payload     []byte
	Attempts    int
	AvailableAt time.Time `bson:"availableAt"`
}

func (s *Store) enqueue(ctx context.Context, key string, msg outbox.Message, when time.Time) error {
	msg.SchemaVersion, msg.EventID = 1, uuid.NewString()
	payload, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	_, err = s.events().InsertOne(ctx, eventDocument{ID: msg.EventID, FileID: msg.FileID, Key: key, Payload: payload, AvailableAt: when})
	return err
}

func (s *Store) ClaimEvent(ctx context.Context, token string) (outbox.Event, bool, error) {
	now := time.Now()
	filter := due("leaseUntil", now)
	filter["publishedAt"], filter["availableAt"] = nil, bson.M{"$lte": now}
	var doc eventDocument
	err := s.events().FindOneAndUpdate(ctx, filter, bson.M{
		"$set": bson.M{"leaseToken": token, "leaseUntil": now.Add(30 * time.Second)},
		"$inc": bson.M{"attempts": 1},
	}, options.FindOneAndUpdate().SetSort(ordered("availableAt")).SetReturnDocument(options.After)).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return outbox.Event{}, false, nil
	}
	if err != nil {
		return outbox.Event{}, false, err
	}
	return outbox.Event{ID: doc.ID, Key: doc.Key, Payload: doc.Payload, Attempts: doc.Attempts}, true, nil
}

func (s *Store) RetryEvent(ctx context.Context, id, token string, at time.Time) error {
	return s.releaseEvent(ctx, id, token, bson.M{"availableAt": at})
}

func (s *Store) PublishEvent(ctx context.Context, id, token string) error {
	return s.releaseEvent(ctx, id, token, bson.M{"publishedAt": time.Now()})
}

func (s *Store) releaseEvent(ctx context.Context, id, token string, fields bson.M) error {
	_, err := s.events().UpdateOne(ctx, bson.M{"_id": id, "leaseToken": token}, bson.M{
		"$set": fields, "$unset": bson.M{"leaseToken": "", "leaseUntil": ""},
	})
	return err
}
