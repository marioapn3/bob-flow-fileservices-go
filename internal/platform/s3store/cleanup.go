package s3store

import (
	"context"
	"errors"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func (s *Store) RemoveVersions(ctx context.Context, bucket, prefix string, exact bool) (bool, error) {
	if bucket == "" || prefix == "" {
		return false, errors.New("cleanup requires a bucket and key prefix")
	}
	out, err := s.client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{
		Bucket: aws.String(bucket), Prefix: aws.String(prefix), MaxKeys: aws.Int32(100),
	})
	if err != nil {
		return false, err
	}
	items := make([]types.ObjectIdentifier, 0, len(out.Versions)+len(out.DeleteMarkers))
	for _, v := range out.Versions {
		if !exact || aws.ToString(v.Key) == prefix {
			items = append(items, types.ObjectIdentifier{Key: v.Key, VersionId: v.VersionId})
		}
	}
	for _, m := range out.DeleteMarkers {
		if !exact || aws.ToString(m.Key) == prefix {
			items = append(items, types.ObjectIdentifier{Key: m.Key, VersionId: m.VersionId})
		}
	}
	for _, item := range items {
		if aws.ToString(item.VersionId) == "" {
			return false, errors.New("cleanup needs an explicit S3 version")
		}
		_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: item.Key, VersionId: item.VersionId})
		if err != nil {
			return false, err
		}
	}
	// A truncated prefix page can have more matching versions after these removals.
	if exact && len(items) == 0 {
		return true, nil
	}
	return !aws.ToBool(out.IsTruncated), nil
}
