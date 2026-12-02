package httpapi

import (
	"context"
	"net/http"
	"time"

	"blob-flow/internal/access"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
)

type grantRequest struct {
	Variant string `json:"variant"`
}

func registerFileAccess(r chi.Router, service *access.Service) {
	r.Post("/access", func(w http.ResponseWriter, r *http.Request) {
		id, ok := fileID(w, r)
		var body grantRequest
		if !ok || !decodeUpload(w, r, &body) {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		grant, err := service.Grant(ctx, id, body.Variant, Subject(ctx), "", "", "")
		writeUpload(w, http.StatusOK, grant, err)
	})
	r.Delete("/", func(w http.ResponseWriter, r *http.Request) {
		id, ok := fileID(w, r)
		if !ok {
			return
		}
		if _, ok = idempotencyKey(w, r); !ok {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		err := service.Delete(ctx, id, Subject(ctx))
		writeUpload(w, http.StatusAccepted, map[string]string{"fileId": id, "statusUrl": "/v1/files/" + id}, err)
	})
}

func registerInternal(router chi.Router, service *access.Service) {
	router.Use(middleware.NoCache)
	router.NotFound(notFound)
	router.Route("/files/{id}", func(r chi.Router) {
		r.Post("/bindings", func(w http.ResponseWriter, r *http.Request) {
			id, ok := fileID(w, r)
			var body access.BindRequest
			if !ok || !decodeUpload(w, r, &body) {
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
			defer cancel()
			binding, err := service.Bind(ctx, id, Subject(ctx), body)
			writeUpload(w, http.StatusOK, map[string]string{"bindingId": binding}, err)
		})
		r.Delete("/bindings/{bindingId}", func(w http.ResponseWriter, r *http.Request) {
			id, ok := fileID(w, r)
			if !ok {
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
			defer cancel()
			err := service.Release(ctx, id, Subject(ctx), chi.URLParam(r, "bindingId"))
			if err != nil {
				writeUpload(w, http.StatusNoContent, nil, err)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		})
		r.Post("/access", func(w http.ResponseWriter, r *http.Request) {
			id, ok := fileID(w, r)
			var body struct {
				grantRequest
				BindingID string `json:"bindingId"`
				ViewerID  string `json:"viewerId"`
			}
			if !ok || !decodeUpload(w, r, &body) {
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
			defer cancel()
			grant, err := service.Grant(ctx, id, body.Variant, "", Subject(ctx), body.BindingID, body.ViewerID)
			writeUpload(w, http.StatusOK, grant, err)
		})
	})
}

func onlyService(subject string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if Subject(r.Context()) != subject {
			writeError(w, http.StatusForbidden, "FORBIDDEN", "Service identity is not authorized")
			return
		}
		next.ServeHTTP(w, r)
	})
}
