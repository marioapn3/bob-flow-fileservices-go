package config

import (
	"errors"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
)

type API struct {
	Addr             string
	MetricsAddr      string
	JWTIssuer        string
	JWTAudience      string
	JWTPublicKeyFile string
	OriginalBucket   string
	S3Endpoint       string
	S3PublicEndpoint string
}

func LoadAPI() (API, error) {
	cfg := API{
		Addr:             os.Getenv("API_ADDR"),
		MetricsAddr:      os.Getenv("METRICS_ADDR"),
		JWTIssuer:        os.Getenv("JWT_ISSUER"),
		JWTAudience:      os.Getenv("JWT_AUDIENCE"),
		JWTPublicKeyFile: os.Getenv("JWT_PUBLIC_KEY_FILE"),
		OriginalBucket:   os.Getenv("S3_ORIGINAL_BUCKET"),
		S3Endpoint:       os.Getenv("S3_ENDPOINT"),
		S3PublicEndpoint: os.Getenv("S3_PUBLIC_ENDPOINT"),
	}
	if cfg.Addr == "" {
		cfg.Addr = ":8080"
	}
	if cfg.MetricsAddr == "" {
		cfg.MetricsAddr = "127.0.0.1:8081"
	}
	if !validListenAddr(cfg.Addr) || !validListenAddr(cfg.MetricsAddr) || cfg.Addr == cfg.MetricsAddr {
		return API{}, errors.New("API_ADDR and METRICS_ADDR must be distinct host:port addresses with numeric ports")
	}
	if strings.TrimSpace(cfg.JWTIssuer) == "" || strings.TrimSpace(cfg.JWTAudience) == "" || strings.TrimSpace(cfg.JWTPublicKeyFile) == "" {
		return API{}, errors.New("JWT_ISSUER, JWT_AUDIENCE and JWT_PUBLIC_KEY_FILE are required")
	}
	if strings.TrimSpace(cfg.OriginalBucket) == "" {
		return API{}, errors.New("S3_ORIGINAL_BUCKET is required")
	}
	if !validEndpoint(cfg.S3Endpoint) || !validEndpoint(cfg.S3PublicEndpoint) {
		return API{}, errors.New("S3_ENDPOINT and S3_PUBLIC_ENDPOINT must be HTTP(S) origins")
	}
	return cfg, nil
}

func validEndpoint(value string) bool {
	if value == "" {
		return true
	}
	u, err := url.Parse(value)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Hostname() != "" &&
		u.User == nil && (u.Path == "" || u.Path == "/") && !u.ForceQuery && u.RawQuery == "" && u.Fragment == ""
}

func validListenAddr(addr string) bool {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	number, err := strconv.ParseUint(port, 10, 16)
	return err == nil && number != 0
}
