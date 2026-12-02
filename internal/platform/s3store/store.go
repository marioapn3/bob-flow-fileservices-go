package s3store

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"blob-flow/internal/upload/application"
	"blob-flow/internal/upload/domain"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

const sessionMetadata = "upload-session"

type Store struct {
	client  *s3.Client
	presign *s3.PresignClient
}

func New(cfg aws.Config, endpoint, publicEndpoint string) *Store {
	clientFor := func(address string) *s3.Client {
		return s3.NewFromConfig(cfg, func(o *s3.Options) {
			if address != "" {
				o.BaseEndpoint = aws.String(address)
				o.UsePathStyle = true
			}
			o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		})
	}
	client := clientFor(endpoint)
	signingClient := client
	if publicEndpoint != "" {
		signingClient = clientFor(publicEndpoint)
	}
	presign := s3.NewPresignClient(signingClient, func(o *s3.PresignOptions) {
		o.Presigner = v4.NewSigner(func(o *v4.SignerOptions) { o.DisableHeaderHoisting = true })
	})
	return &Store{client: client, presign: presign}
}

func (s *Store) CheckVersioning(ctx context.Context, bucket string) error {
	out, err := s.client.GetBucketVersioning(ctx, &s3.GetBucketVersioningInput{Bucket: aws.String(bucket)})
	if err != nil || out.Status != types.BucketVersioningStatusEnabled {
		return errors.New("original bucket must be accessible and versioning enabled")
	}
	return nil
}

func (s *Store) SignPut(ctx context.Context, o domain.Object, ttl time.Duration) (application.Grant, error) {
	req, err := s.presign.PresignPutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(o.Bucket), Key: aws.String(o.Key),
		ContentType: aws.String(o.ContentType), ContentLength: aws.Int64(o.SizeBytes),
		IfNoneMatch: aws.String("*"), ChecksumSHA256: aws.String(o.SHA256),
		Metadata: map[string]string{sessionMetadata: o.SessionID},
	}, s3.WithPresignExpires(ttl))
	if err != nil {
		return application.Grant{}, err
	}
	return grant(req, ttl), nil
}

func (s *Store) CreateMultipart(ctx context.Context, o domain.Object) (string, error) {
	out, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket: aws.String(o.Bucket), Key: aws.String(o.Key), ContentType: aws.String(o.ContentType),
		ChecksumAlgorithm: types.ChecksumAlgorithmSha256, ChecksumType: types.ChecksumTypeComposite,
		Metadata: map[string]string{sessionMetadata: o.SessionID},
	})
	if err != nil {
		return "", err
	}
	id := aws.ToString(out.UploadId)
	if id == "" {
		return "", errors.New("storage did not return a multipart upload ID")
	}
	return id, nil
}

func (s *Store) SignPart(ctx context.Context, o domain.Object, p domain.Part, ttl time.Duration) (application.Grant, error) {
	req, err := s.presign.PresignUploadPart(ctx, &s3.UploadPartInput{
		Bucket: aws.String(o.Bucket), Key: aws.String(o.Key), UploadId: aws.String(o.UploadID),
		PartNumber: aws.Int32(int32(p.Number)), ContentLength: aws.Int64(o.PartBytes(p.Number)),
		ChecksumSHA256: aws.String(p.Checksum),
	}, s3.WithPresignExpires(ttl))
	if err != nil {
		return application.Grant{}, err
	}
	return grant(req, ttl), nil
}

func (s *Store) CompleteMultipart(ctx context.Context, o domain.Object, manifest []domain.Part) (string, error) {
	uploaded, err := s.client.ListParts(ctx, &s3.ListPartsInput{
		Bucket: aws.String(o.Bucket), Key: aws.String(o.Key), UploadId: aws.String(o.UploadID),
		MaxParts: aws.Int32(int32(len(manifest) + 1)),
	})
	if err != nil {
		return "", multipartError(err)
	}
	if aws.ToBool(uploaded.IsTruncated) || len(uploaded.Parts) != len(manifest) {
		return "", application.ErrIncomplete
	}
	parts := make([]types.CompletedPart, 0, len(manifest))
	for i, p := range manifest {
		stored := uploaded.Parts[i]
		if int(aws.ToInt32(stored.PartNumber)) != p.Number || aws.ToString(stored.ETag) != p.ETag ||
			aws.ToInt64(stored.Size) != o.PartBytes(p.Number) || aws.ToString(stored.ChecksumSHA256) != p.Checksum {
			return "", domain.ErrEvidence
		}
		parts = append(parts, types.CompletedPart{PartNumber: stored.PartNumber, ETag: stored.ETag, ChecksumSHA256: stored.ChecksumSHA256})
	}
	out, err := s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket: aws.String(o.Bucket), Key: aws.String(o.Key), UploadId: aws.String(o.UploadID),
		IfNoneMatch: aws.String("*"), ChecksumSHA256: aws.String(o.SHA256), ChecksumType: types.ChecksumTypeComposite,
		MpuObjectSize: aws.Int64(o.SizeBytes), MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
	}, func(o *s3.Options) { o.Retryer = aws.NopRetryer{} })
	if err != nil {
		return "", multipartError(err)
	}
	return aws.ToString(out.VersionId), nil
}

func (s *Store) Head(ctx context.Context, o domain.Object, version string) (domain.Evidence, error) {
	input := &s3.HeadObjectInput{Bucket: aws.String(o.Bucket), Key: aws.String(o.Key), ChecksumMode: types.ChecksumModeEnabled}
	if version != "" {
		input.VersionId = aws.String(version)
	}
	out, err := s.client.HeadObject(ctx, input)
	if err != nil {
		var response *smithyhttp.ResponseError
		if errors.As(err, &response) && response.HTTPStatusCode() == http.StatusNotFound {
			return domain.Evidence{}, application.ErrIncomplete
		}
		return domain.Evidence{}, err
	}
	if version != "" && aws.ToString(out.VersionId) != version {
		return domain.Evidence{}, errors.New("storage returned a different object version")
	}
	return domain.Evidence{
		Version: aws.ToString(out.VersionId), ContentType: aws.ToString(out.ContentType),
		SizeBytes: aws.ToInt64(out.ContentLength), SHA256: aws.ToString(out.ChecksumSHA256),
		SessionID: out.Metadata[sessionMetadata], ChecksumType: string(out.ChecksumType),
	}, nil
}

func (s *Store) AbortMultipart(ctx context.Context, o domain.Object) error {
	_, err := s.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket: aws.String(o.Bucket), Key: aws.String(o.Key), UploadId: aws.String(o.UploadID),
	})
	if errorCode(err) == "NoSuchUpload" {
		return nil
	}
	return err
}

func multipartError(err error) error {
	switch errorCode(err) {
	case "NoSuchUpload", "InvalidPart", "ConditionalRequestConflict", "PreconditionFailed":
		return application.ErrIncomplete
	case "BadDigest", "InvalidPartOrder", "EntityTooSmall":
		return domain.ErrEvidence
	default:
		return err
	}
}

func errorCode(err error) string {
	var apiError smithy.APIError
	if errors.As(err, &apiError) {
		return apiError.ErrorCode()
	}
	return ""
}

func grant(req *v4.PresignedHTTPRequest, ttl time.Duration) application.Grant {
	headers := make(map[string]string, len(req.SignedHeader))
	for name, value := range req.SignedHeader {
		if !strings.EqualFold(name, "Host") {
			headers[strings.ToLower(name)] = strings.Join(value, ",")
		}
	}
	return application.Grant{Method: req.Method, URL: req.URL, Headers: headers, ExpiresIn: int64(ttl / time.Second)}
}
