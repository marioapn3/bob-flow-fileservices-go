package auth

import (
	"crypto/rsa"
	"errors"
	"strings"

	"github.com/golang-jwt/jwt/v5"
)

type Verifier struct {
	parser *jwt.Parser
	key    *rsa.PublicKey
}

func NewVerifier(publicKeyPEM []byte, issuer, audience string) (*Verifier, error) {
	if strings.TrimSpace(issuer) == "" || strings.TrimSpace(audience) == "" {
		return nil, errors.New("JWT issuer and audience are required")
	}
	key, err := jwt.ParseRSAPublicKeyFromPEM(publicKeyPEM)
	if err != nil || key.N.BitLen() < 2048 {
		return nil, errors.New("JWT public key must be an RSA PEM key of at least 2048 bits")
	}
	// shortcut: one configured key, use issuer-managed JWKS once key rotation is required.
	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{jwt.SigningMethodRS256.Alg()}),
		jwt.WithIssuer(issuer),
		jwt.WithAudience(audience),
		jwt.WithExpirationRequired(),
	)
	return &Verifier{parser: parser, key: key}, nil
}

func (v *Verifier) Verify(rawToken string) (string, error) {
	var claims jwt.RegisteredClaims
	_, err := v.parser.ParseWithClaims(rawToken, &claims, func(*jwt.Token) (any, error) {
		return v.key, nil
	})
	if err != nil || len(claims.Subject) > 255 || strings.ContainsRune(claims.Subject, 0) || strings.TrimSpace(claims.Subject) == "" {
		return "", errors.New("invalid access token")
	}
	return claims.Subject, nil
}
