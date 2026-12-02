package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/png"
	"strings"
	"testing"
	"time"

	"blob-flow/internal/upload"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMaintenance(t *testing.T) {
	pool := localDB(t)
	token := tokenFor(t)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	s3client := s3.New(s3.Options{Region: "us-east-1", UsePathStyle: true, BaseEndpoint: aws.String("http://127.0.0.1:4566"),
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", "")})
	var pngData bytes.Buffer
	if err := png.Encode(&pngData, image.NewNRGBA(image.Rect(0, 0, 200, 180))); err != nil {
		t.Fatal(err)
	}
	input := initPayload("image/png", pngData.Bytes(), sha(pngData.Bytes()))
	start := func() upload.InitResponse {
		t.Helper()
		code, body, err := control(token, "POST", "/uploads", uuid.NewString(), input)
		if code != 201 || err != nil {
			t.Fatalf("init returned %d %v", code, err)
		}
		var session upload.InitResponse
		if err := json.Unmarshal(body, &session); err != nil {
			t.Fatal(err)
		}
		return session
	}
	countVersions := func(bucket, prefix string) int {
		return countStorageVersions(t, ctx, bucket, prefix)
	}

	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	file := start()
	put(t, *file.Upload.Grant, pngData.Bytes(), 200)
	exec(`UPDATE upload_sessions SET next_check_at=clock_timestamp() WHERE file_id=$1`, file.FileID)
	waitFor(t, ctx, func() bool {
		var status string
		var reconciled bool
		return pool.QueryRow(ctx, `SELECT f.status,s.reconciled FROM files f JOIN upload_sessions s ON s.file_id=f.id WHERE f.id=$1`,
			file.FileID).Scan(&status, &reconciled) == nil && status == "READY" && reconciled
	})
	path := "/" + file.FileID
	code, _, err := control(token, "POST", path+"/complete", "after-reconciliation", upload.PartsRequest{SessionID: file.SessionID})
	if code != 200 || err != nil {
		t.Fatalf("reconciled completion not replayable: %d %v", code, err)
	}
	var sourceKey string
	if err := pool.QueryRow(ctx, `SELECT source_key FROM files WHERE id=$1`, file.FileID).Scan(&sourceKey); err != nil {
		t.Fatal(err)
	}

	prefix := "private/" + file.FileID + "/1/" + uuid.NewString() + "/"
	_, err = s3client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("blob-flow-delivery"), Key: aws.String(prefix + "thumb.webp"),
		Body: strings.NewReader("abandoned worker fixture")})
	if err != nil {
		t.Fatal("put abandoned worker fixture failed")
	}
	exec(`INSERT INTO delivery_attempts(lease_token,file_id,object_bucket,object_prefix,next_check_at)
		VALUES(gen_random_uuid(),$1,'blob-flow-delivery',$2,clock_timestamp())`, file.FileID, prefix)
	waitFor(t, ctx, func() bool {
		return countVersions("blob-flow-delivery", prefix) == 0
	})
	if countVersions("blob-flow-delivery", "private/"+file.FileID+"/") != 2 {
		t.Fatal("sweep modified published variants")
	}

	code, _, err = control(token, "DELETE", path, "delete-test", nil)
	if code != 202 || err != nil {
		t.Fatalf("delete returned %d %v", code, err)
	}
	waitFor(t, ctx, func() bool {
		var status string
		return pool.QueryRow(ctx, `SELECT status FROM files WHERE id=$1`, file.FileID).Scan(&status) == nil && status == "DELETED"
	})
	if countVersions("blob-flow-original", sourceKey) != 0 || countVersions("blob-flow-delivery", "private/"+file.FileID+"/") != 0 {
		t.Fatal("DELETED file retains object versions")
	}

	aborted := start()
	code, _, err = control(token, "POST", "/"+aborted.FileID+"/abort", "abort", map[string]string{"sessionId": aborted.SessionID})
	if code != 200 || err != nil {
		t.Fatalf("abort returned %d %v", code, err)
	}
	put(t, *aborted.Upload.Grant, pngData.Bytes(), 200)
	exec(`UPDATE upload_sessions SET next_check_at=clock_timestamp() WHERE file_id=$1`, aborted.FileID)
	waitFor(t, ctx, func() bool {
		var cleaned bool
		return pool.QueryRow(ctx, `SELECT cleanup_at IS NOT NULL FROM upload_sessions WHERE file_id=$1`, aborted.FileID).Scan(&cleaned) == nil && cleaned
	})
}

func TestQuota(t *testing.T) {
	requireIntegration(t)
	owner := "quota-" + uuid.NewString()
	token := signToken(t, "blob-flow-local", "blob-flow", owner, "jwt")
	data := []byte("quota test object")
	payload := initPayload("image/png", data, sha(data))
	count := make(chan int, 24)
	for range 24 {
		go func() {
			code, _, _ := control(token, "POST", "/uploads", uuid.NewString(), payload)
			count <- code
		}()
	}
	created, limited := 0, 0
	for range 24 {
		switch code := <-count; code {
		case 201:
			created++
		case 429:
			limited++
		default:
			t.Fatalf("unexpected quota response %d", code)
		}
	}
	var active int64
	var err error
	if usingMongo() {
		active, err = localMongo(t).Collection("files").CountDocuments(t.Context(), bson.M{"owner": owner, "state": "PENDING"})
	} else {
		err = localDB(t).QueryRow(t.Context(), `SELECT count(*) FROM upload_sessions WHERE owner_id=$1 AND state='PENDING'`, owner).Scan(&active)
	}
	if err != nil || active != 20 || created != 20 || limited != 4 {
		t.Fatalf("quota mismatch: %d active, %d created, %d limited (%v)", active, created, limited, err)
	}
	path := "/" + uuid.NewString() + "/parts"
	limitedByRedis := false
	for range 70 {
		code, body, err := control(token, "POST", path, "", upload.PartsRequest{SessionID: uuid.NewString()})
		if err != nil {
			t.Fatal(err)
		}
		if code == 429 && bytes.Contains(body, []byte("RATE_LIMITED")) {
			limitedByRedis = true
			break
		}
	}
	if !limitedByRedis {
		t.Fatal("redis token bucket did not reject burst")
	}
}

func countStorageVersions(t *testing.T, ctx context.Context, bucket, prefix string) int {
	t.Helper()
	client := s3.New(s3.Options{Region: "us-east-1", UsePathStyle: true, BaseEndpoint: aws.String("http://127.0.0.1:4566"),
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", "")})
	out, err := client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String(bucket), Prefix: aws.String(prefix)})
	if err != nil {
		t.Fatal("list test versions failed")
	}
	return len(out.Versions) + len(out.DeleteMarkers)
}
