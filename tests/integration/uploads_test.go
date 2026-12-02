package integration

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	"blob-flow/internal/upload"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

const apiURL = "http://127.0.0.1:8080/v1/files"

var client = &http.Client{Timeout: 20 * time.Second}

func TestUploads(t *testing.T) {
	requireIntegration(t)
	token, otherToken := tokenFor(t), tokenFor(t)
	count := completionCounter(t)
	checkCompletion := func(fileID string) {
		t.Helper()
		jobs, commands, err := count(t.Context(), fileID)
		if err != nil || jobs != 1 || commands != 1 {
			t.Fatalf("first completion produced %d jobs and %d commands: %v", jobs, commands, err)
		}
	}
	run := func(method, path, key string, value any, want int, dest any) {
		t.Helper()
		status, body, err := control(token, method, path, key, value)
		if err != nil || status != want {
			t.Fatalf("%s %s returned %d, want %d: %s (%v)", method, path, status, want, body, err)
		}
		if dest != nil {
			if err := json.Unmarshal(body, dest); err != nil {
				t.Fatal(err)
			}
		}
	}

	data := []byte("direct upload integration fixture")
	initKey := uuid.NewString()
	image := initPayload("image/png", data, sha(data))
	var single, replay upload.InitResponse
	run("POST", "/uploads", initKey, image, 201, &single)
	run("POST", "/uploads", initKey, image, 200, &replay)
	if single.FileID != replay.FileID || single.SessionID != replay.SessionID ||
		!single.ExpiresAt.Equal(replay.ExpiresAt) || single.Upload.Mode != "single" {
		t.Fatal("init replay did not reuse the single upload session")
	}
	changed := image
	changed.Filename = "another-file.png"
	run("POST", "/uploads", initKey, changed, 409, nil)
	path := "/" + single.FileID
	singleComplete := upload.PartsRequest{SessionID: single.SessionID}
	run("POST", path+"/complete", "complete", singleComplete, 409, nil)
	status, _, err := control(otherToken, "GET", path, "", nil)
	if err != nil || status != 404 {
		t.Fatalf("non-owner metadata access returned %d (%v)", status, err)
	}
	status, _, err = control(otherToken, "POST", path+"/complete", "complete", singleComplete)
	if err != nil || status != 404 {
		t.Fatalf("non-owner completion returned %d (%v)", status, err)
	}
	corrupt := bytes.Clone(data)
	corrupt[0] ^= 1
	put(t, *single.Upload.Grant, corrupt, 400)
	put(t, *single.Upload.Grant, data, 200)
	put(t, *single.Upload.Grant, data, 412)
	completeConcurrently(t, token, path, singleComplete)
	checkCompletion(single.FileID)
	run("POST", path+"/complete", "complete", singleComplete, 200, nil)
	var metadata upload.Metadata
	run("GET", path, "", nil, 200, &metadata)
	if metadata.Status == "PENDING_UPLOAD" || metadata.SizeBytes != int64(len(data)) || metadata.Visibility != "private" {
		t.Fatalf("unexpected metadata %+v", metadata)
	}
	run("POST", path+"/abort", "abort", map[string]string{"sessionId": single.SessionID}, 409, nil)

	multipart := bytes.Repeat([]byte("v"), (20<<20)+1)
	first, second, last := multipart[:8<<20], multipart[8<<20:16<<20], multipart[16<<20:]
	segments := [][]byte{first, second, last}
	partHashes := make([]byte, 0, 3*sha256.Size)
	manifest := make([]upload.Part, len(segments))
	for i, segment := range segments {
		digest := sha256.Sum256(segment)
		partHashes = append(partHashes, digest[:]...)
		manifest[i] = upload.Part{Number: i + 1, Checksum: base64.StdEncoding.EncodeToString(digest[:])}
	}
	video := initPayload("video/mp4", multipart, sha(partHashes))
	var multi upload.InitResponse
	run("POST", "/uploads", uuid.NewString(), video, 201, &multi)
	if multi.Upload.Mode != "multipart" || multi.Upload.PartCount != 3 || multi.Upload.PartSizeBytes != 8<<20 {
		t.Fatal("unexpected multipart instructions")
	}
	path = "/" + multi.FileID
	partsRequest := upload.PartsRequest{SessionID: multi.SessionID, Parts: manifest}
	var parts struct {
		Parts []upload.PartGrant
	}
	run("POST", path+"/parts", "", partsRequest, 200, &parts)
	if len(parts.Parts) != len(segments) {
		t.Fatal("wrong number of part grants")
	}
	for i, grant := range parts.Parts {
		if grant.Number != i+1 {
			t.Fatal("unexpected part number")
		}
		manifest[i].ETag = put(t, grant.Grant, segments[i], 200)
	}
	wrong := append([]upload.Part(nil), manifest...)
	wrong[0].ETag = `"wrong-etag"`
	run("POST", path+"/complete", "bad-etag", upload.PartsRequest{SessionID: multi.SessionID, Parts: wrong}, 422, nil)
	completeConcurrently(t, token, path, partsRequest)
	checkCompletion(multi.FileID)
	run("POST", path+"/complete", "complete", partsRequest, 200, nil)
	run("POST", path+"/complete", "complete", upload.PartsRequest{SessionID: multi.SessionID, Parts: wrong}, 409, nil)

	var abandoned upload.InitResponse
	run("POST", "/uploads", uuid.NewString(), video, 201, &abandoned)
	path = "/" + abandoned.FileID
	abort := map[string]string{"sessionId": abandoned.SessionID}
	run("POST", path+"/abort", "abort", abort, 200, nil)
	run("POST", path+"/abort", "abort", abort, 200, nil)
	run("POST", path+"/complete", "complete", abort, 409, nil)
	run("GET", path, "", nil, 200, &metadata)
	if metadata.Status != "EXPIRED" {
		t.Fatalf("aborted upload has status %s", metadata.Status)
	}
}

func completeConcurrently(t *testing.T, token, path string, payload upload.PartsRequest) {
	t.Helper()
	const workers = 6
	results := make(chan int, workers)
	for range workers {
		go func() {
			status, body, err := control(token, "POST", path+"/complete", "complete", payload)
			if err != nil || (status != 200 && status != 202) {
				t.Errorf("concurrent completion returned %d: %s (%v)", status, body, err)
			}
			results <- status
		}()
	}
	accepted := 0
	for range workers {
		if <-results == 202 {
			accepted++
		}
	}
	if accepted != 1 {
		t.Fatalf("concurrent completion produced %d new acceptances, want 1", accepted)
	}
}

func control(token, method, path, key string, value any) (int, []byte, error) {
	return apiRequest(token, method, apiURL+path, key, value)
}

func apiRequest(token, method, url, key string, value any) (int, []byte, error) {
	var body io.Reader
	if value != nil {
		data, err := json.Marshal(value)
		if err != nil {
			return 0, nil, err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, 64<<10))
	return res.StatusCode, data, err
}

func put(t *testing.T, grant upload.Grant, data []byte, want int) string {
	t.Helper()
	req, err := http.NewRequest(grant.Method, grant.URL, bytes.NewReader(data))
	if err != nil || req.URL.Host != "127.0.0.1:4566" {
		t.Fatal("grant must target the local S3 emulator")
	}
	for name, value := range grant.Headers {
		if name != "content-length" {
			req.Header.Set(name, value)
		}
	}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal("failed to contact local S3")
	}
	defer res.Body.Close()
	if res.StatusCode != want {
		var failure struct{ Code string }
		_ = xml.NewDecoder(io.LimitReader(res.Body, 2048)).Decode(&failure)
		t.Fatalf("S3 returned %d (%s), want %d", res.StatusCode, failure.Code, want)
	}
	return res.Header.Get("ETag")
}

func initPayload(contentType string, data []byte, digest string) upload.InitRequest {
	return upload.InitRequest{Filename: "fixture", ContentType: contentType, SizeBytes: int64(len(data)),
		Purpose: "chat_attachment", Checksum: upload.Checksum{Algorithm: "SHA256", Value: digest}}
}

func sha(data []byte) string {
	sum := sha256.Sum256(data)
	return base64.StdEncoding.EncodeToString(sum[:])
}

func tokenFor(t *testing.T) string {
	return signToken(t, "blob-flow-local", "blob-flow", "integration-"+uuid.NewString(), "jwt")
}

func signToken(t *testing.T, issuer, audience, subject, keyName string) string {
	t.Helper()
	pem, err := os.ReadFile("../../.local/" + keyName + "-private.pem")
	if err != nil {
		t.Fatal(err)
	}
	key, err := jwt.ParseRSAPrivateKeyFromPEM(pem)
	if err != nil {
		t.Fatal(err)
	}
	token, err := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.RegisteredClaims{
		Issuer: issuer, Audience: jwt.ClaimStrings{audience},
		Subject: subject, ExpiresAt: jwt.NewNumericDate(time.Now().Add(2 * time.Minute)),
	}).SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return token
}
