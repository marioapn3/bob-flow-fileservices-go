package mongostore

import (
	"context"
	"errors"
	"strings"
	"time"

	"blob-flow/internal/access"
	"blob-flow/internal/upload"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func (s *Store) LookupDelivery(ctx context.Context, id, variant, owner, service, binding string) (access.Object, error) {
	file, err := retrieveFile(s.files().FindOne(ctx, bson.M{"_id": strings.ToLower(id), "status": "READY"}))
	if err != nil {
		return access.Object{}, err
	}
	if service == "" {
		if file.Owner != owner && file.Visibility != "public" {
			return access.Object{}, upload.ErrNotFound
		}
	} else {
		err = s.bindings().FindOne(ctx, bson.M{"_id": strings.ToLower(binding), "fileId": file.ID, "service": service}).Err()
		if errors.Is(err, mongo.ErrNoDocuments) {
			return access.Object{}, upload.ErrNotFound
		}
		if err != nil {
			return access.Object{}, err
		}
	}
	for _, v := range file.Variants {
		if v.Name == variant {
			return access.Object{Bucket: v.Bucket, Key: v.Key, Version: v.Version, Visibility: file.Visibility}, nil
		}
	}
	return access.Object{}, upload.ErrNotFound
}

func (s *Store) Bind(ctx context.Context, id, service string, in access.BindRequest) (string, error) {
	return transaction(ctx, s, func(ctx context.Context) (string, error) {
		file, err := s.lockFile(ctx, id, in.OwnerID)
		if err != nil {
			return "", err
		}
		if file.Status != "READY" || (in.ResourceType == "chat_message" && file.Purpose != "chat_attachment") ||
			(in.ResourceType == "profile" && file.Purpose != "avatar") {
			return "", upload.ErrConflict
		}
		filter := bson.M{"fileId": file.ID, "service": service, "resourceType": in.ResourceType, "resourceId": in.ResourceID}
		var result struct {
			ID string `bson:"_id"`
		}
		err = s.bindings().FindOneAndUpdate(ctx, filter, bson.M{"$setOnInsert": bson.M{"_id": uuid.NewString()}},
			options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After)).Decode(&result)
		return result.ID, err
	})
}

// Both bind and delete write the file document so snapshot isolation cannot permit write skew.
func (s *Store) lockFile(ctx context.Context, id, owner string) (fileDocument, error) {
	return retrieveFile(s.files().FindOneAndUpdate(ctx, bson.M{"_id": strings.ToLower(id), "owner": owner},
		bson.M{"$inc": bson.M{"bindingFence": 1}}))
}

func (s *Store) Release(ctx context.Context, id, service, binding string) error {
	_, err := s.bindings().DeleteOne(ctx, bson.M{"_id": strings.ToLower(binding), "fileId": strings.ToLower(id), "service": service})
	return err
}

func (s *Store) Delete(ctx context.Context, id, owner string) error {
	_, err := transaction(ctx, s, func(ctx context.Context) (bool, error) {
		file, err := s.lockFile(ctx, id, owner)
		if err != nil {
			return false, err
		}
		switch file.Status {
		case "DELETING", "DELETED":
			return true, nil
		case "READY", "FAILED", "REJECTED", "EXPIRED":
		default:
			return false, upload.ErrConflict
		}
		now := time.Now()
		if file.RetentionUntil.After(now) {
			return false, upload.ErrConflict
		}
		err = s.bindings().FindOne(ctx, bson.M{"fileId": file.ID}).Err()
		if err == nil {
			return false, upload.ErrConflict
		}
		if !errors.Is(err, mongo.ErrNoDocuments) {
			return false, err
		}
		_, err = s.files().UpdateByID(ctx, file.ID, set(bson.M{"status": "DELETING", "deleteRequestedAt": now, "updatedAt": now}))
		return err == nil, err
	})
	return err
}
