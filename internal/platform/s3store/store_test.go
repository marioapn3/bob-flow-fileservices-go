package s3store

import (
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"blob-flow/internal/upload"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
)

func TestSignedUploadHeaders(t *testing.T) {
	store := New(aws.Config{Region: "us-east-1", Credentials: credentials.NewStaticCredentialsProvider("test", "test", "")},
		"http://s3:4566", "http://127.0.0.1:4566")
	object := upload.Object{
		Bucket: "media-original", Key: "image/original", ContentType: "image/png", SizeBytes: 1024,
		SessionID: "test-session", SHA256: "test-checksum",
	}
	put, err := store.SignPut(t.Context(), object, 60*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	checkGrant(t, put, map[string]string{
		"content-type": "image/png", "content-length": "1024", "if-none-match": "*",
		"x-amz-checksum-sha256": "test-checksum", "x-amz-meta-upload-session": "test-session",
	})
	object.UploadID, object.PartSize = "test-upload", 768
	part, err := store.SignPart(t.Context(), object, upload.Part{Number: 2, Checksum: "last-part"}, 60*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	checkGrant(t, part, map[string]string{"content-length": "256", "x-amz-checksum-sha256": "last-part"})
}

func checkGrant(t *testing.T, grant upload.Grant, headers map[string]string) {
	t.Helper()
	u, err := url.Parse(grant.URL)
	if err != nil {
		t.Fatal(err)
	}
	if u.Host != "127.0.0.1:4566" || u.Query().Get("X-Amz-Expires") != "60" {
		t.Fatal("presign endpoint or expiry differs from grant")
	}
	signed := strings.Split(u.Query().Get("X-Amz-SignedHeaders"), ";")
	for name, value := range headers {
		if grant.Headers[name] != value || !slices.Contains(signed, name) {
			t.Errorf("incorrect signed %s header", name)
		}
	}
}
