package httpapi

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"blob-flow/internal/access"
	"blob-flow/internal/platform/auth"
	"blob-flow/internal/upload"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type subjectKey struct{}

func Subject(ctx context.Context) string {
	subject, _ := ctx.Value(subjectKey{}).(string)
	return subject
}

type InternalAuth struct {
	Verifier *auth.Verifier
	Subject  string
}

type IssueLimiter func(context.Context, string) (bool, error)

func Routers(checkSchema func(context.Context) error, verifier *auth.Verifier, logger *slog.Logger, uploads *upload.Service, accessService *access.Service, internalAuth InternalAuth, issueLimiter IssueLimiter, operational prometheus.Collector) (public, admin http.Handler) {
	requestDuration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "blob_flow_http_request_duration_seconds",
		Help: "API request duration in seconds by route and status.",
	}, []string{"route", "status"})
	registry := prometheus.NewRegistry()
	registry.MustRegister(requestDuration, collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	if operational != nil {
		registry.MustRegister(operational)
	}

	api := chi.NewRouter()
	api.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			requestID := rand.Text()
			w.Header().Set("X-Request-ID", requestID)
			writer := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			next.ServeHTTP(writer, r)
			elapsed := time.Since(start)
			route := chi.RouteContext(r.Context()).RoutePattern()
			if route == "" {
				route = "unmatched"
			}
			requestDuration.WithLabelValues(route, strconv.Itoa(writer.Status())).Observe(elapsed.Seconds())
			logger.InfoContext(r.Context(), "request", "request_id", requestID, "route", route,
				"status", writer.Status(), "duration_ms", elapsed.Milliseconds())
		})
	})
	api.Get("/health/live", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, http.StatusOK, map[string]string{"status": "live"})
	})
	api.Get("/health/ready", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := checkSchema(ctx); err != nil {
			writeError(w, http.StatusServiceUnavailable, "NOT_READY", "Database is not ready")
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	api.NotFound(notFound)
	v1 := chi.NewRouter()
	v1.NotFound(notFound)
	registerUploads(v1, uploads, accessService, issueLimiter)
	api.Mount("/v1", requireBearer(verifier)(v1))
	if internalAuth.Verifier != nil {
		internal := chi.NewRouter()
		registerInternal(internal, accessService)
		api.Mount("/internal/v1", requireBearer(internalAuth.Verifier)(onlyService(internalAuth.Subject, internal)))
	}

	metrics := chi.NewRouter()
	metrics.Get("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}).ServeHTTP)
	return api, metrics
}

func requireBearer(verifier *auth.Verifier) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			headers := r.Header.Values("Authorization")
			if len(headers) == 1 {
				scheme, token, ok := strings.Cut(headers[0], " ")
				if ok && strings.EqualFold(scheme, "Bearer") {
					subject, err := verifier.Verify(strings.TrimLeft(token, " "))
					if err == nil {
						next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), subjectKey{}, subject)))
						return
					}
				}
			}
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED", "Valid bearer token required")
		})
	}
}

func notFound(w http.ResponseWriter, _ *http.Request) {
	writeError(w, http.StatusNotFound, "NOT_FOUND", "Route not found")
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]string{
		"code":      code,
		"message":   message,
		"requestId": w.Header().Get("X-Request-ID"),
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
