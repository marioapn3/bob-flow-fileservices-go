package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"image"
	"image/png"
	"io"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"blob-flow/internal/upload"

	"github.com/google/uuid"
)

func TestRollout(t *testing.T) {
	baseline := os.Getenv("BLOB_FLOW_ROLLBACK_IMAGE")
	if baseline == "" {
		t.Skip("set BLOB_FLOW_ROLLBACK_IMAGE to a retained local baseline image")
	}
	pool := localDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	token := tokenFor(t)
	session := uploadMedia(t, token, "image/png", pngFixture(t))
	path := "/" + session.FileID
	waitFor(t, ctx, func() bool {
		var status string
		return pool.QueryRow(ctx, `SELECT status FROM files WHERE id=$1`, session.FileID).Scan(&status) == nil && status == "READY"
	})
	run := func(args ...string) string {
		t.Helper()
		out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("docker command failed: %v %s", err, out)
		}
		return strings.TrimSpace(string(out))
	}
	container := run("compose", "ps", "-q", "api")
	image := run("inspect", "-f", "{{.Image}}", container)
	candidate := "blob-flow-api:rehearsal-candidate"
	run("tag", image, candidate)
	switchImage := func(image string) error {
		cmd := exec.Command("docker", "compose", "-f", "../../compose.yaml", "-f", "../../deployments/compose/api-image.yaml",
			"up", "-d", "--no-deps", "--wait", "--wait-timeout", "25", "api")
		cmd.Env = append(os.Environ(), "BLOB_FLOW_API_IMAGE="+image)
		out, err := cmd.CombinedOutput()
		if err != nil {
			return errors.New(strings.TrimSpace(string(out)))
		}
		return nil
	}
	t.Cleanup(func() { _ = switchImage(candidate) })
	for _, version := range []string{baseline, candidate} {
		if err := switchImage(version); err != nil {
			t.Fatal(err)
		}
		code, body, err := control(token, "GET", path, "", nil)
		if err != nil || code != 200 || !bytes.Contains(body, []byte(`"status":"READY"`)) {
			t.Fatal("ready file reference was not preserved during image switch", code, err)
		}
	}
}

func TestRecovery(t *testing.T) {
	if os.Getenv("BLOB_FLOW_RECOVERY") != "1" {
		t.Skip("requires a disposable Compose stack")
	}
	checkPublication := publicationChecker(t)
	dbService := "postgres"
	if usingMongo() {
		dbService = "mongo"
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	compose := func(args ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, "docker", append([]string{"compose"}, args...)...)
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("compose command failed: %v %s", err, output)
		}
	}
	t.Cleanup(func() {
		_ = exec.Command("docker", "compose", "start", dbService, "rabbitmq", "image-worker", "redis").Run()
	})
	compose("stop", "image-worker", "rabbitmq")
	token := tokenFor(t)
	uploadSession := uploadMedia(t, token, "image/png", pngFixture(t))
	published, err := checkPublication(ctx, uploadSession.FileID)
	if err != nil || published {
		t.Fatal("buffered event was lost during broker outage", err)
	}
	compose("start", "--wait", "--wait-timeout", "35", "rabbitmq")
	waitFor(t, ctx, func() bool {
		published, err := checkPublication(ctx, uploadSession.FileID)
		return err == nil && published
	})
	compose("start", "image-worker")
	waitFor(t, ctx, func() bool {
		m, ok := readMetadata(token, uploadSession.FileID)
		return ok && m.Status == "READY"
	})
	compose("stop", dbService)
	for _, endpoint := range []struct {
		path string
		code int
	}{{"live", 200}, {"ready", 503}} {
		response, err := client.Get("http://127.0.0.1:8080/health/" + endpoint.path)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != endpoint.code {
			t.Fatalf("%s returned %d", endpoint.path, response.StatusCode)
		}
	}
	compose("start", "--wait", "--wait-timeout", "20", dbService)
	waitFor(t, ctx, func() bool {
		code, body, err := control(token, "GET", "/"+uploadSession.FileID, "", nil)
		return err == nil && code == 200 && bytes.Contains(body, []byte(`"status":"READY"`))
	})
	compose("stop", "redis")
	data := pngFixture(t)
	code, _, err := control(token, "POST", "/uploads", uuid.NewString(), initPayload("image/png", data, sha(data)))
	if err != nil || code != 503 {
		t.Fatalf("Redis outage returned %d: %v", code, err)
	}
	code, _, err = control(token, "GET", "/"+uploadSession.FileID, "", nil)
	if err != nil || code != 200 {
		t.Fatalf("Redis outage impacted file reads: %d %v", code, err)
	}
	compose("start", "--wait", "--wait-timeout", "15", "redis")
}

type sample struct {
	id                 string
	video              bool
	started, completed time.Time
	init, complete     time.Duration
}

func TestLocalLoad(t *testing.T) {
	if os.Getenv("BLOB_FLOW_LOAD") != "1" {
		t.Skip("enable local load rehearsal explicitly")
	}
	pool := localDB(t)
	tokens := make([]string, 16)
	for i := range tokens {
		tokens[i] = tokenFor(t)
	}
	imageData := pngFixture(t)
	videoData, err := os.ReadFile("../fixtures/tiny.mp4")
	if err != nil {
		t.Fatal(err)
	}
	for _, rate := range []int{6, 18, 60} {
		size := 3 * rate
		received := make(chan sample, size)
		slots := make(chan struct{}, 32)
		ticker := time.NewTicker(time.Second / time.Duration(rate))
		begin := time.Now()
		for i := range size {
			<-ticker.C
			slots <- struct{}{}
			go func() {
				defer func() { <-slots }()
				mime, data := "image/png", imageData
				if i%10 == 0 {
					mime, data = "video/mp4", videoData
				}
				received <- uploadSample(tokens[i%len(tokens)], mime, data)
			}()
		}
		ticker.Stop()
		stored := make(map[string]sample, size)
		ids := make([]string, 0, size)
		var initTimes, completeTimes []time.Duration
		for range size {
			result := <-received
			if result.id == "" {
				t.Fatal("local load upload failed")
			}
			ids = append(ids, result.id)
			stored[result.id] = result
			initTimes = append(initTimes, result.init)
			completeTimes = append(completeTimes, result.complete)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		waitFor(t, ctx, func() bool {
			var ready int
			err := pool.QueryRow(ctx, `SELECT count(*) FROM files WHERE id=ANY($1::uuid[]) AND status='READY'`, ids).Scan(&ready)
			return err == nil && ready == size
		})
		rows, err := pool.Query(ctx, `SELECT f.id, f.updated_at, f.source_size, sum(v.size_bytes)::bigint FROM files f
			JOIN file_variants v ON v.file_id=f.id WHERE f.id=ANY($1::uuid[]) GROUP BY f.id`, ids)
		if err != nil {
			t.Fatal(err)
		}
		var readyTimes, imageTimes, videoTimes []time.Duration
		var sourceBytes, variantBytes int64
		for rows.Next() {
			var id string
			var ready time.Time
			var source, variant int64
			if err := rows.Scan(&id, &ready, &source, &variant); err != nil {
				t.Fatal(err)
			}
			timing := max(0, ready.Sub(stored[id].completed))
			readyTimes = append(readyTimes, timing)
			if stored[id].video {
				videoTimes = append(videoTimes, timing)
			} else {
				imageTimes = append(imageTimes, timing)
			}
			sourceBytes += source
			variantBytes += variant
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		cancel()
		t.Logf("target=%d/s jobs=%d seconds_to_drain=%.2f init_p95_ms=%.1f complete_p95_ms=%.1f ready_p95_ms=%.1f image_p95_ms=%.1f video_p95_ms=%.1f source_bytes=%d variant_bytes=%d",
			rate, size, time.Since(begin).Seconds(), p95(initTimes), p95(completeTimes), p95(readyTimes), p95(imageTimes), p95(videoTimes), sourceBytes, variantBytes)
	}
}

func p95(values []time.Duration) float64 {
	slices.Sort(values)
	return float64(values[(len(values)*95+99)/100-1]) / float64(time.Millisecond)
}

func pngFixture(t *testing.T) []byte {
	t.Helper()
	var file bytes.Buffer
	if err := png.Encode(&file, image.NewNRGBA(image.Rect(0, 0, 96, 64))); err != nil {
		t.Fatal(err)
	}
	return file.Bytes()
}

func uploadSample(token, mime string, data []byte) sample {
	result := sample{started: time.Now(), video: mime == "video/mp4"}
	code, body, err := control(token, "POST", "/uploads", uuid.NewString(), initPayload(mime, data, sha(data)))
	result.init = time.Since(result.started)
	var session upload.InitResponse
	if code != 201 || err != nil || json.Unmarshal(body, &session) != nil || session.Upload == nil {
		return sample{}
	}
	request, err := http.NewRequest("PUT", session.Upload.URL, bytes.NewReader(data))
	if err != nil || request.URL.Host != "127.0.0.1:4566" {
		return sample{}
	}
	for name, value := range session.Upload.Headers {
		if name != "content-length" {
			request.Header.Set(name, value)
		}
	}
	response, err := client.Do(request)
	if err != nil {
		return sample{}
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
	response.Body.Close()
	if response.StatusCode != 200 {
		return sample{}
	}
	begin := time.Now()
	code, _, err = control(token, "POST", "/"+session.FileID+"/complete", "load", upload.PartsRequest{SessionID: session.SessionID})
	result.completed = time.Now()
	result.complete = result.completed.Sub(begin)
	if err != nil || code != 202 {
		return sample{}
	}
	result.id = session.FileID
	return result
}
