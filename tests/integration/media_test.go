package integration

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"image"
	"image/jpeg"
	"image/png"
	"os"
	"testing"
	"time"

	"blob-flow/internal/upload"

	"github.com/google/uuid"
)

func TestMedia(t *testing.T) {
	requireIntegration(t)
	token := tokenFor(t)
	var pngFixture bytes.Buffer
	if err := png.Encode(&pngFixture, image.NewNRGBA(image.Rect(0, 0, 640, 400))); err != nil {
		t.Fatal(err)
	}
	oversize := bytes.Clone(pngFixture.Bytes())
	binary.BigEndian.PutUint32(oversize[16:20], 9000)
	binary.BigEndian.PutUint32(oversize[20:24], 9000)
	binary.BigEndian.PutUint32(oversize[29:33], crc32.ChecksumIEEE(oversize[12:29]))
	video, err := os.ReadFile("../fixtures/tiny.mp4")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, mime, status string
		data               []byte
		width, height      int
	}{
		{"alpha_png", "image/png", "READY", pngFixture.Bytes(), 640, 400},
		{"exif_orientation", "image/jpeg", "READY", rotatedJPEG(t), 160, 240},
		{"short_h264", "video/mp4", "READY", video, 160, 96},
		{"corrupt", "image/png", "REJECTED", []byte("bad png"), 0, 0},
		{"pixel_limit", "image/png", "REJECTED", oversize, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			session := uploadMedia(t, token, tc.mime, tc.data)
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			var metadata upload.Metadata
			waitFor(t, ctx, func() bool {
				current, ok := readMetadata(token, session.FileID)
				if !ok {
					return false
				}
				switch current.Status {
				case "READY", "FAILED", "REJECTED":
					if current.Status != tc.status {
						t.Fatalf("unexpected media state %s", current.Status)
					}
					metadata = current
					return true
				}
				return false
			})
			if tc.status != "READY" {
				return
			}
			if metadata.Width != tc.width || metadata.Height != tc.height || metadata.Visibility != "private" || len(metadata.Variants) != 2 {
				t.Fatalf("invalid ready metadata %+v", metadata)
			}
			for _, v := range metadata.Variants {
				w, widthOK := v["width"].(float64)
				h, heightOK := v["height"].(float64)
				if !widthOK || !heightOK || w > float64(tc.width) || h > float64(tc.height) {
					t.Fatal("variant exceeded source dimensions")
				}
				code, body, err := control(token, "POST", "/"+session.FileID+"/access", "", map[string]any{"variant": v["name"]})
				var grant struct{ URL string }
				if err != nil || code != 200 || json.Unmarshal(body, &grant) != nil {
					t.Fatal("variant grant failed", code, err)
				}
				checkVariant(t, grant.URL)
			}
		})
	}
}

func rotatedJPEG(t *testing.T) []byte {
	t.Helper()
	var source bytes.Buffer
	if err := jpeg.Encode(&source, image.NewRGBA(image.Rect(0, 0, 240, 160)), nil); err != nil {
		t.Fatal(err)
	}
	// A TIFF IFD with one SHORT field sets EXIF Orientation to 6.
	tiff := make([]byte, 26)
	copy(tiff, "II")
	binary.LittleEndian.PutUint16(tiff[2:], 42)
	binary.LittleEndian.PutUint32(tiff[4:], 8)
	binary.LittleEndian.PutUint16(tiff[8:], 1)
	binary.LittleEndian.PutUint16(tiff[10:], 0x0112)
	binary.LittleEndian.PutUint16(tiff[12:], 3)
	binary.LittleEndian.PutUint32(tiff[14:], 1)
	binary.LittleEndian.PutUint16(tiff[18:], 6)
	app1 := append([]byte("Exif\x00\x00"), tiff...)
	result := []byte{0xff, 0xd8, 0xff, 0xe1}
	result = binary.BigEndian.AppendUint16(result, uint16(len(app1)+2))
	return append(append(result, app1...), source.Bytes()[2:]...)
}

func uploadMedia(t *testing.T, token, mime string, data []byte) upload.InitResponse {
	t.Helper()
	status, body, err := control(token, "POST", "/uploads", uuid.NewString(), initPayload(mime, data, sha(data)))
	if status != 201 || err != nil {
		t.Fatalf("init upload failed: %d %v", status, err)
	}
	var session upload.InitResponse
	if err := json.Unmarshal(body, &session); err != nil {
		t.Fatal(err)
	}
	put(t, *session.Upload.Grant, data, 200)
	status, body, err = control(token, "POST", "/"+session.FileID+"/complete", "complete", upload.PartsRequest{SessionID: session.SessionID})
	if status != 202 || err != nil {
		t.Fatalf("complete upload failed: %d %s %v", status, body, err)
	}
	return session
}
