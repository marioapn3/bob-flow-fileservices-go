package cloudfront

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDeliverySigner(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "private.pem")
	if err := os.WriteFile(file, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}), 0600); err != nil {
		t.Fatal(err)
	}
	signer, err := New("https://media.example.invalid", "viewer-key", file)
	if err != nil {
		t.Fatal(err)
	}
	private, err := signer.DeliveryURL(t.Context(), "delivery", "private/file/thumb.webp", "version", "private", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(private)
	if err != nil || u.Query().Get("Signature") == "" || u.Query().Get("Expires") == "" ||
		u.Query().Get("Key-Pair-Id") != "viewer-key" || u.Path != "/private/file/thumb.webp" {
		t.Fatal("private URL missing signed scope")
	}
	public, err := signer.DeliveryURL(t.Context(), "delivery", "public/file/thumb.webp", "version", "public", 0)
	if err != nil || public != "https://media.example.invalid/public/file/thumb.webp" {
		t.Fatal("public URL has an unexpected scope", err)
	}
	if _, err := signer.DeliveryURL(t.Context(), "delivery", "private/file/thumb.webp", "version", "public", 0); err == nil {
		t.Fatal("public grant accepted a private object key")
	}
}
