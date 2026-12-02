package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"image"
	"image/png"
	"net/http"
	"net/url"
	"testing"
	"time"

	"blob-flow/internal/access"
	"blob-flow/internal/upload"

	"github.com/google/uuid"
)

func TestAccess(t *testing.T) {
	requireIntegration(t)
	ownerID := "owner-" + uuid.NewString()
	owner := signToken(t, "blob-flow-local", "blob-flow", ownerID, "jwt")
	viewer := tokenFor(t)
	core := signToken(t, "blob-flow-core-local", "blob-flow-internal", "nest-core", "service")
	otherService := signToken(t, "blob-flow-core-local", "blob-flow-internal", "unregistered", "service")
	var source bytes.Buffer
	if err := png.Encode(&source, image.NewRGBA(image.Rect(0, 0, 384, 320))); err != nil {
		t.Fatal(err)
	}
	session := uploadMedia(t, owner, "image/png", source.Bytes())
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	ready := func(id string) {
		t.Helper()
		waitFor(t, ctx, func() bool {
			m, ok := readMetadata(owner, id)
			return ok && m.Status == "READY"
		})
	}
	ready(session.FileID)
	path := "/" + session.FileID
	coreURL := "http://127.0.0.1:8080/internal/v1/files" + path
	call := func(token, method, url string, want int, payload, dest any) {
		t.Helper()
		code, body, err := apiRequest(token, method, url, "phase-five", payload)
		if err != nil || code != want {
			t.Fatalf("%s returned %d want %d: %s (%v)", method, code, want, body, err)
		}
		if dest != nil {
			if err := json.Unmarshal(body, dest); err != nil {
				t.Fatal(err)
			}
		}
	}
	request := map[string]string{"variant": "thumb"}
	var grant access.Grant
	call(owner, "POST", apiURL+path+"/access", 200, request, &grant)
	if grant.ExpiresInSeconds != 60 {
		t.Fatal("unexpected grant lifetime")
	}
	checkVariant(t, grant.URL)
	call(viewer, "POST", apiURL+path+"/access", 404, request, nil)
	var files struct{ Files []upload.Metadata }
	call(viewer, "POST", apiURL+"/batch", 200, map[string][]string{"ids": {session.FileID}}, &files)
	if len(files.Files) != 0 {
		t.Fatal("batch leaked private file")
	}
	call(owner, "POST", apiURL+"/batch", 200, map[string][]string{"ids": {session.FileID}}, &files)
	if len(files.Files) != 1 || len(files.Files[0].Variants) != 2 {
		t.Fatal("owner batch omitted ready variants")
	}

	bind := access.BindRequest{OwnerID: ownerID, ResourceType: "chat_message", ResourceID: "message-1"}
	call(viewer, "POST", coreURL+"/bindings", 401, bind, nil)
	call(otherService, "POST", coreURL+"/bindings", 403, bind, nil)
	var attached, replayed map[string]string
	call(core, "POST", coreURL+"/bindings", 200, bind, &attached)
	call(core, "POST", coreURL+"/bindings", 200, bind, &replayed)
	binding := attached["bindingId"]
	if binding == "" || binding != replayed["bindingId"] {
		t.Fatal("binding replay changed identity")
	}
	share := map[string]string{"variant": "thumb", "bindingId": binding, "viewerId": "viewer-1"}
	call(core, "POST", coreURL+"/access", 200, share, &grant)
	checkVariant(t, grant.URL)
	call(owner, "DELETE", apiURL+path, 409, nil, nil)
	call(core, "DELETE", coreURL+"/bindings/"+binding, 204, nil, nil)
	call(core, "POST", coreURL+"/access", 404, share, nil)
	call(owner, "DELETE", apiURL+path, 202, nil, nil)
	call(core, "POST", coreURL+"/bindings", 409, bind, nil)
	call(owner, "POST", apiURL+path+"/access", 404, request, nil)

	avatar := initPayload("image/png", source.Bytes(), sha(source.Bytes()))
	avatar.Purpose = "avatar"
	var public upload.InitResponse
	call(owner, "POST", apiURL+"/uploads", 201, avatar, &public)
	put(t, *public.Upload.Grant, source.Bytes(), 200)
	call(owner, "POST", apiURL+"/"+public.FileID+"/complete", 202, upload.PartsRequest{SessionID: public.SessionID}, nil)
	ready(public.FileID)
	call(viewer, "POST", apiURL+"/"+public.FileID+"/access", 200, request, &grant)
	checkVariant(t, grant.URL)
	meta, ok := readMetadata(viewer, public.FileID)
	if !ok || len(meta.Variants) != 2 {
		t.Fatal("missing avatar variants")
	}
	for _, v := range meta.Variants {
		w, ok := v["width"].(float64)
		if !ok || w != v["height"] || w > 320 {
			t.Fatal("public avatar crop invalid")
		}
	}

	racing := uploadMedia(t, owner, "image/png", source.Bytes())
	ready(racing.FileID)
	start := make(chan struct{})
	bindResult, deleteResult := make(chan int, 1), make(chan int, 1)
	go func() {
		<-start
		code, _, _ := apiRequest(core, "POST", "http://127.0.0.1:8080/internal/v1/files/"+racing.FileID+"/bindings", "", bind)
		bindResult <- code
	}()
	go func() {
		<-start
		code, _, _ := control(owner, "DELETE", "/"+racing.FileID, "race-delete", nil)
		deleteResult <- code
	}()
	close(start)
	bound, deleted := <-bindResult, <-deleteResult
	if (bound != 200 || deleted != 409) && (bound != 409 || deleted != 202) {
		t.Fatalf("bind and delete must have one winner, got %d and %d", bound, deleted)
	}
}

func checkVariant(t *testing.T, deliveryURL string) {
	t.Helper()
	response, err := client.Get(deliveryURL)
	if err != nil {
		t.Fatal("signed derivative request failed")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK || response.Header.Get("Content-Type") != "image/webp" {
		var failure struct{ Code string }
		_ = xml.NewDecoder(response.Body).Decode(&failure)
		parsed, _ := url.Parse(deliveryURL)
		t.Fatalf("unexpected derivative response %d (%s), signed headers %s",
			response.StatusCode, failure.Code, parsed.Query().Get("X-Amz-SignedHeaders"))
	}
}
