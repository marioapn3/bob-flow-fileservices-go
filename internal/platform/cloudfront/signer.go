package cloudfront

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/cloudfront/sign"
)

type Signer struct {
	origin *url.URL
	keys   *sign.URLSigner
}

func New(origin, keyID, keyFile string) (*Signer, error) {
	u, err := url.Parse(origin)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || (u.Path != "" && u.Path != "/") ||
		u.RawQuery != "" || u.Fragment != "" || keyID == "" || keyFile == "" {
		return nil, errors.New("CloudFront requires an HTTPS origin and signing key")
	}
	key, err := sign.LoadPEMPrivKeyFile(keyFile)
	if err != nil {
		return nil, errors.New("invalid CloudFront private key")
	}
	return &Signer{origin: u, keys: sign.NewURLSigner(keyID, key)}, nil
}

func (s *Signer) DeliveryURL(_ context.Context, _, key, _, visibility string, ttl time.Duration) (string, error) {
	if (visibility != "private" && visibility != "public") || !strings.HasPrefix(key, visibility+"/") {
		return "", errors.New("invalid delivery prefix")
	}
	u := *s.origin
	u.Path = "/" + key
	if visibility == "public" {
		return u.String(), nil
	}
	return s.keys.Sign(u.String(), time.Now().Add(ttl))
}
