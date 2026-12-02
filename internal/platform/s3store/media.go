package s3store

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func (s *Store) DeliveryURL(ctx context.Context, bucket, key, version, _ string, ttl time.Duration) (string, error) {
	out, err := s.presign.PresignGetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(version),
	}, s3.WithPresignExpires(ttl), s3.WithPresignClientFromClientOptions(func(o *s3.Options) {
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	}))
	if err != nil {
		return "", err
	}
	return out.URL, nil
}

func (s *Store) Download(ctx context.Context, bucket, key, version string, size int64, dst io.Writer) error {
	if version == "" || version == "null" || size <= 0 {
		return errors.New("invalid pinned source")
	}
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(version)})
	if err != nil {
		return err
	}
	defer out.Body.Close()
	if aws.ToInt64(out.ContentLength) != size || aws.ToString(out.VersionId) != version {
		return errors.New("source identity changed")
	}
	n, err := io.Copy(dst, io.LimitReader(out.Body, size+1))
	if err != nil {
		return err
	}
	if n != size {
		return errors.New("source size changed")
	}
	return nil
}

func (s *Store) PutVariant(ctx context.Context, bucket, key, path, cacheControl string) (string, int64, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer file.Close()
	sum := sha256.New()
	size, err := io.Copy(sum, io.LimitReader(file, 8<<20+1))
	if err != nil || size == 0 || size > 8<<20 {
		return "", 0, errors.New("invalid variant size")
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		return "", 0, err
	}
	digest := base64.StdEncoding.EncodeToString(sum.Sum(nil))
	out, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key),
		Body: file, ContentLength: aws.Int64(size), ContentType: aws.String("image/webp"), CacheControl: aws.String(cacheControl),
		IfNoneMatch: aws.String("*"), ChecksumSHA256: aws.String(digest)})
	if err != nil {
		if errorCode(err) != "PreconditionFailed" {
			return "", 0, err
		}
		existing, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), ChecksumMode: types.ChecksumModeEnabled})
		if err != nil {
			return "", 0, err
		}
		if aws.ToInt64(existing.ContentLength) != size || aws.ToString(existing.ChecksumSHA256) != digest {
			return "", 0, errors.New("existing variant content mismatch")
		}
		if version := aws.ToString(existing.VersionId); version != "" && version != "null" {
			return version, size, nil
		}
		return "", 0, errors.New("existing variant is unversioned")
	}
	version := aws.ToString(out.VersionId)
	if version == "" || version == "null" {
		return "", 0, errors.New("delivery version missing")
	}
	return version, size, nil
}
