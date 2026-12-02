package domain

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"unicode"
)

var (
	ErrInvalid  = errors.New("invalid upload request")
	ErrTooLarge = errors.New("size exceeds the upload limit")
	ErrEvidence = errors.New("upload does not match the declared size, type, or checksum")
)

const (
	SingleLimit = 20 << 20
	VideoLimit  = 250 << 20
	PartSize    = 8 << 20
)

type Checksum struct {
	Algorithm string `json:"algorithm"`
	Value     string `json:"value"`
}
type InitRequest struct {
	Filename    string   `json:"filename"`
	ContentType string   `json:"contentType"`
	SizeBytes   int64    `json:"sizeBytes"`
	Purpose     string   `json:"purpose"`
	Checksum    Checksum `json:"checksum"`
}
type Part struct {
	Number   int    `json:"partNumber"`
	Checksum string `json:"checksum"`
	ETag     string `json:"etag,omitempty"`
}
type Object struct {
	Bucket, Key, SessionID, ContentType, SHA256, UploadID string
	SizeBytes, PartSize                                   int64
}

func (o Object) PartCount() int { return int((o.SizeBytes + o.PartSize - 1) / o.PartSize) }
func (o Object) PartBytes(number int) int64 {
	return min(o.PartSize, o.SizeBytes-int64(number-1)*o.PartSize)
}

type Evidence struct {
	Version, ContentType, SHA256, SessionID string
	ChecksumType                            string
	SizeBytes                               int64
}

func (e Evidence) Versioned() bool {
	return e.Version != "" && e.Version != "null" && e.SHA256 != "" && e.SizeBytes > 0
}

func ValidateInit(in InitRequest) (string, error) {
	if len(in.Filename) > 255 || strings.TrimSpace(in.Filename) == "" ||
		strings.IndexFunc(in.Filename, unicode.IsControl) >= 0 || in.SizeBytes <= 0 ||
		(in.Purpose != "chat_attachment" && in.Purpose != "avatar") || in.Checksum.Algorithm != "SHA256" || DecodeDigest(in.Checksum.Value) == nil {
		return "", ErrInvalid
	}
	switch in.ContentType {
	case "image/jpeg", "image/png", "image/webp":
		if in.SizeBytes > SingleLimit {
			return "", ErrTooLarge
		}
	case "video/mp4", "video/quicktime":
		if in.Purpose == "avatar" {
			return "", ErrInvalid
		}
		if in.SizeBytes > VideoLimit {
			return "", ErrTooLarge
		}
	default:
		return "", ErrInvalid
	}
	return Kind(in.ContentType), nil
}

func ValidateManifest(object Object, parts []Part) error {
	if object.PartSize == 0 {
		if len(parts) != 0 {
			return ErrInvalid
		}
		return nil
	}
	if len(parts) != object.PartCount() {
		return ErrInvalid
	}
	sum := sha256.New()
	for i, part := range parts {
		digest := DecodeDigest(part.Checksum)
		if part.Number != i+1 || digest == nil || len(part.ETag) < 3 || len(part.ETag) > 128 ||
			!strings.HasPrefix(part.ETag, `"`) || !strings.HasSuffix(part.ETag, `"`) {
			return ErrInvalid
		}
		sum.Write(digest)
	}
	if base64.StdEncoding.EncodeToString(sum.Sum(nil)) != object.SHA256 {
		return ErrEvidence
	}
	return nil
}

func Matches(object Object, e Evidence) bool {
	if object.SizeBytes != e.SizeBytes || object.ContentType != e.ContentType || object.SessionID != e.SessionID {
		return false
	}
	if object.PartSize == 0 {
		return e.SHA256 == object.SHA256 && (e.ChecksumType == "" || e.ChecksumType == "FULL_OBJECT")
	}
	if e.ChecksumType != "" && e.ChecksumType != "COMPOSITE" {
		return false
	}
	return e.SHA256 == object.SHA256+"-"+strconv.Itoa(object.PartCount()) || (e.ChecksumType == "COMPOSITE" && e.SHA256 == object.SHA256)
}

func Kind(contentType string) string {
	kind, _, _ := strings.Cut(contentType, "/")
	return kind
}

func DecodeDigest(value string) []byte {
	if len(value) != base64.StdEncoding.EncodedLen(sha256.Size) {
		return nil
	}
	decoded, err := base64.StdEncoding.Strict().DecodeString(value)
	if err != nil || len(decoded) != sha256.Size {
		return nil
	}
	return decoded
}
