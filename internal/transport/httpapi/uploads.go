package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"blob-flow/internal/access"
	"blob-flow/internal/upload"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
)

func registerUploads(router chi.Router, service *upload.Service, accessService *access.Service, limiter IssueLimiter) {
	router.Route("/files", func(r chi.Router) {
		r.Use(middleware.NoCache)
		r.Post("/batch", func(w http.ResponseWriter, r *http.Request) {
			var input struct {
				IDs []string `json:"ids"`
			}
			if !decodeUpload(w, r, &input) {
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
			defer cancel()
			files, err := service.Batch(ctx, Subject(ctx), input.IDs)
			writeUpload(w, http.StatusOK, map[string]any{"files": files}, err)
		})
		r.Post("/uploads", func(w http.ResponseWriter, r *http.Request) {
			key, ok := idempotencyKey(w, r)
			var input upload.InitRequest
			if !ok || !decodeUpload(w, r, &input) || !allowIssue(w, r, limiter) {
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
			defer cancel()
			result, created, err := service.Init(ctx, Subject(ctx), key, input)
			status := http.StatusOK
			if created {
				status = http.StatusCreated
			}
			writeUpload(w, status, result, err)
		})
		r.Route("/{id}", func(r chi.Router) {
			registerFileAccess(r, accessService)
			r.Get("/", func(w http.ResponseWriter, r *http.Request) {
				id, ok := fileID(w, r)
				if !ok {
					return
				}
				ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
				defer cancel()
				result, err := service.Metadata(ctx, Subject(ctx), id)
				writeUpload(w, http.StatusOK, result, err)
			})
			r.Post("/parts", func(w http.ResponseWriter, r *http.Request) {
				id, ok := fileID(w, r)
				var input upload.PartsRequest
				if !ok || !decodeUpload(w, r, &input) || !validateSessionID(w, input.SessionID) || !allowIssue(w, r, limiter) {
					return
				}
				ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
				defer cancel()
				parts, err := service.SignParts(ctx, Subject(ctx), id, input)
				writeUpload(w, http.StatusOK, map[string]any{"parts": parts}, err)
			})
			r.Post("/complete", func(w http.ResponseWriter, r *http.Request) {
				id, ok := fileID(w, r)
				if !ok {
					return
				}
				_, ok = idempotencyKey(w, r)
				var input upload.PartsRequest
				if !ok || !decodeUpload(w, r, &input) || !validateSessionID(w, input.SessionID) {
					return
				}
				ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
				defer cancel()
				result, accepted, err := service.Complete(ctx, Subject(ctx), id, w.Header().Get("X-Request-ID"), input)
				status := http.StatusOK
				if accepted {
					status = http.StatusAccepted
				}
				writeUpload(w, status, result, err)
			})
			r.Post("/abort", func(w http.ResponseWriter, r *http.Request) {
				id, ok := fileID(w, r)
				if !ok {
					return
				}
				_, ok = idempotencyKey(w, r)
				var input struct {
					SessionID string `json:"sessionId"`
				}
				if !ok || !decodeUpload(w, r, &input) || !validateSessionID(w, input.SessionID) {
					return
				}
				ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
				defer cancel()
				result, err := service.Abort(ctx, Subject(ctx), id, input.SessionID)
				writeUpload(w, http.StatusOK, result, err)
			})
		})
	})
}

func allowIssue(w http.ResponseWriter, r *http.Request, limiter IssueLimiter) bool {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	allowed, err := limiter(ctx, Subject(ctx))
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "UPLOAD_UNAVAILABLE", "Upload admission temporarily unavailable")
		return false
	}
	if !allowed {
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "RATE_LIMITED", "Upload grant rate limit reached")
	}
	return allowed
}

func idempotencyKey(w http.ResponseWriter, r *http.Request) (string, bool) {
	values := r.Header.Values("Idempotency-Key")
	if len(values) == 1 && len(values[0]) > 0 && len(values[0]) <= 128 {
		for _, char := range values[0] {
			if char < 33 || char > 126 || char == ',' {
				writeError(w, http.StatusBadRequest, "INVALID_IDEMPOTENCY_KEY", "Provide one Idempotency-Key of up to 128 visible ASCII characters")
				return "", false
			}
		}
		return values[0], true
	}
	writeError(w, http.StatusBadRequest, "INVALID_IDEMPOTENCY_KEY", "Provide one Idempotency-Key of up to 128 visible ASCII characters")
	return "", false
}

func decodeUpload(w http.ResponseWriter, r *http.Request, input any) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	decoder.DisallowUnknownFields()
	err := decoder.Decode(input)
	if err == nil {
		err = decoder.Decode(new(json.RawMessage))
		if errors.Is(err, io.EOF) {
			return true
		}
	}
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		writeError(w, http.StatusRequestEntityTooLarge, "BODY_TOO_LARGE", "Request body exceeds 64 KiB")
		return false
	}
	writeError(w, http.StatusBadRequest, "INVALID_JSON", "Expected one JSON request object")
	return false
}

func fileID(w http.ResponseWriter, r *http.Request) (string, bool) {
	id := chi.URLParam(r, "id")
	if len(id) == 36 && uuid.Validate(id) == nil {
		return id, true
	}
	notFound(w, r)
	return "", false
}

func validateSessionID(w http.ResponseWriter, id string) bool {
	if len(id) == 36 && uuid.Validate(id) == nil {
		return true
	}
	writeError(w, http.StatusBadRequest, "INVALID_SESSION", "Provide a valid sessionId")
	return false
}

func writeUpload(w http.ResponseWriter, status int, response any, err error) {
	switch {
	case err == nil:
		writeJSON(w, status, response)
	case errors.Is(err, upload.ErrInvalid):
		writeError(w, http.StatusBadRequest, "INVALID_UPLOAD", err.Error())
	case errors.Is(err, upload.ErrTooLarge):
		writeError(w, http.StatusRequestEntityTooLarge, "UPLOAD_TOO_LARGE", err.Error())
	case errors.Is(err, upload.ErrNotFound):
		writeError(w, http.StatusNotFound, "NOT_FOUND", err.Error())
	case errors.Is(err, upload.ErrConflict):
		writeError(w, http.StatusConflict, "UPLOAD_CONFLICT", err.Error())
	case errors.Is(err, upload.ErrExpired):
		writeError(w, http.StatusGone, "UPLOAD_EXPIRED", err.Error())
	case errors.Is(err, upload.ErrIncomplete):
		writeError(w, http.StatusConflict, "UPLOAD_INCOMPLETE", err.Error())
	case errors.Is(err, upload.ErrEvidence):
		writeError(w, http.StatusUnprocessableEntity, "UPLOAD_MISMATCH", err.Error())
	case errors.Is(err, upload.ErrQuota):
		w.Header().Set("Retry-After", "60")
		writeError(w, http.StatusTooManyRequests, "UPLOAD_QUOTA", err.Error())
	default:
		writeError(w, http.StatusServiceUnavailable, "UPLOAD_UNAVAILABLE", "Upload service temporarily unavailable")
	}
}
