package httpapi

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"blob-flow/internal/platform/auth"

	"github.com/golang-jwt/jwt/v5"
)

func TestBearer(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	publicKey := pem.EncodeToMemory(&pem.Block{Type: "RSA PUBLIC KEY", Bytes: x509.MarshalPKCS1PublicKey(&key.PublicKey)})
	verifier, err := auth.NewVerifier(publicKey, "issuer", "blob-flow")
	if err != nil {
		t.Fatal(err)
	}
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := Subject(r.Context()); got != "owner" {
			t.Errorf("subject = %q", got)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	handler := requireBearer(verifier)(next)
	claims := jwt.RegisteredClaims{
		Issuer:    "issuer",
		Audience:  jwt.ClaimStrings{"blob-flow"},
		Subject:   "owner",
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Minute)),
	}
	validToken, err := jwt.NewWithClaims(jwt.SigningMethodRS256, claims).SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(validToken, ".")
	tamperedPayload := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.RegisteredClaims{
		Issuer: claims.Issuer, Audience: claims.Audience, ExpiresAt: claims.ExpiresAt, Subject: "another-owner",
	})
	for _, tc := range []struct {
		name   string
		change func(*jwt.RegisteredClaims)
		method jwt.SigningMethod
	}{
		{name: "valid", method: jwt.SigningMethodRS256},
		{name: "issuer", change: func(c *jwt.RegisteredClaims) { c.Issuer = "other" }, method: jwt.SigningMethodRS256},
		{name: "audience", change: func(c *jwt.RegisteredClaims) { c.Audience = jwt.ClaimStrings{"other"} }, method: jwt.SigningMethodRS256},
		{name: "subject", change: func(c *jwt.RegisteredClaims) { c.Subject = "" }, method: jwt.SigningMethodRS256},
		{name: "missing expiry", change: func(c *jwt.RegisteredClaims) { c.ExpiresAt = nil }, method: jwt.SigningMethodRS256},
		{name: "expired", change: func(c *jwt.RegisteredClaims) { c.ExpiresAt = jwt.NewNumericDate(time.Now().Add(-time.Minute)) }, method: jwt.SigningMethodRS256},
		{name: "different algorithm", method: jwt.SigningMethodRS384},
		{name: "modified payload", method: jwt.SigningMethodRS256},
		{name: "duplicate authorization", method: jwt.SigningMethodRS256},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := claims
			if tc.change != nil {
				tc.change(&current)
			}
			token, err := jwt.NewWithClaims(tc.method, current).SignedString(key)
			if err != nil {
				t.Fatal(err)
			}
			if tc.name == "modified payload" {
				unsigned, err := tamperedPayload.SigningString()
				if err != nil {
					t.Fatal(err)
				}
				token = unsigned + "." + parts[2]
			}
			r := httptest.NewRequest(http.MethodGet, "/v1/files", nil)
			r.Header.Set("Authorization", "Bearer "+token)
			if tc.name == "duplicate authorization" {
				r.Header.Add("Authorization", "Bearer "+token)
			}
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			want := http.StatusUnauthorized
			if tc.name == "valid" {
				want = http.StatusNoContent
			}
			if w.Code != want {
				t.Fatalf("status = %d, want %d", w.Code, want)
			}
		})
	}
}

func TestOperationalEndpoints(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	var dbErr error
	api, admin := Routers(func(context.Context) error { return dbErr }, nil, logger, nil, nil, InternalAuth{}, nil, nil)

	check := func(handler http.Handler, path string, want int) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != want {
			t.Fatalf("%s status = %d, want %d, response = %s", path, w.Code, want, w.Body)
		}
		return w
	}

	check(api, "/health/ready", http.StatusOK)
	dbErr = errors.New("database error details")
	check(api, "/health/live", http.StatusOK)
	w := check(api, "/health/ready", http.StatusServiceUnavailable)
	var body map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["code"] != "NOT_READY" || body["requestId"] == "" || body["requestId"] != w.Header().Get("X-Request-ID") {
		t.Fatalf("unexpected error response: %s", w.Body)
	}
	if strings.Contains(w.Body.String(), dbErr.Error()) {
		t.Fatal("readiness exposed database error")
	}
	check(api, "/v1/files", http.StatusUnauthorized)
	check(api, "/metrics", http.StatusNotFound)
	w = check(admin, "/metrics", http.StatusOK)
	if !strings.Contains(w.Body.String(), `blob_flow_http_request_duration_seconds_count{route="/health/ready",status="503"} 1`) {
		t.Fatal("readiness failure missing from request metrics")
	}
}
