# Direct upload API

All file endpoints require an RS256 Bearer token. The token subject owns the file. Chat attachments are private. The `avatar` purpose accepts images and can opt into public delivery through server configuration. [Access contract](ACCESS.md)

## 1. Start an upload

Call `POST /v1/files/uploads` with an `Idempotency-Key` header and a JSON body.

```json
{
  "filename": "photo.png",
  "contentType": "image/png",
  "sizeBytes": 524288,
  "purpose": "chat_attachment",
  "checksum": {"algorithm": "SHA256", "value": "<base64-digest>"}
}
```

The API accepts JPEG, PNG, and WebP images up to 20 MiB, and MP4 and QuickTime videos up to 250 MiB. At most 20 MiB uses a single PUT and a base64-encoded SHA-256 digest of the file. Larger uploads use 8 MiB parts. For these, hash each part, concatenate the raw 32-byte digests in order, and base64-encode the SHA-256 digest of that concatenation. The final part contains the remaining bytes.

A new session returns `201` with `fileId`, `sessionId`, `status`, `expiresAt`, and `upload`. A replay using the same key and request returns `200` with the existing IDs and current status. A different request with the same key returns `409`. Sessions last 24 hours. A replay can refresh an active single PUT grant for up to five minutes. Terminal or expired sessions omit `upload`.

## 2. Send the bytes directly to S3

For `upload.mode = "single"`, PUT the file to `upload.url` with the returned signed headers. An upload client must send the exact signed content length. In a browser, use a `File` or `Blob` so the browser sets `Content-Length`.

For `upload.mode = "multipart"`, `partCount` and `partSizeBytes` describe the upload. Call `POST /v1/files/{id}/parts` with `sessionId` and up to 16 unique `parts`. Each part includes `partNumber` and its base64 SHA-256 `checksum`. PUT each part using the returned grant. Save each `ETag` response header with its quotes for completion. Grants expire in at most five minutes. To resume an interrupted upload, retain the session ID, uploaded part numbers, checksums, and ETags, then refresh grants for any remaining parts.

## 3. Complete, check status, or abort

- `POST /v1/files/{id}/complete` takes `sessionId`. For multipart, also send every `parts` entry in part-number order, each with `partNumber`, `checksum`, and `etag`. `202` means the verified version, job, and outbox event committed. Identical retries return `200`. Both return `fileId`, `status: "UPLOADED"`, and `statusUrl`.
- `GET /v1/files/{id}` returns the owner's status and upload metadata. An expired or aborted session reports `EXPIRED`. Raw originals stay private.
- `POST /v1/files/{id}/abort` takes `sessionId`. `200` means the session is closed and any unfinished multipart upload was aborted. A previously issued single PUT can still be used until its grant expires. Any object arriving after abort stays quarantined for future cleanup.

Send an `Idempotency-Key` of at most 128 visible ASCII characters on init, complete, and abort. Completion and abort retries are scoped to the file and session. Retries that change an accepted completion manifest return `409`. A missing object or part also returns `409`, so the client can finish uploading and retry. Active sessions past expiry return `410` on completion or part signing. A checksum or manifest mismatch returns `422`.

A short database lease serializes multipart finalization across API replicas. After an ambiguous storage response, a later retry checks the object before attempting to finalize it again. A repeat call can wait for the first completion to commit.

The dispatcher delivers durable commands to the image or video worker. Metadata reports `READY` after the required WebP variants commit. Invalid media reports `REJECTED`, and exhausted processing retries report `FAILED`.

The service allows up to 20 active sessions and 1 GiB in outstanding reservations per owner. Redis caps grant issuance. An outage of Redis pauses new upload grants.

## S3 configuration

On AWS, use a versioned general purpose bucket with Block Public Access enabled and role credentials. Set `AWS_REGION` and `S3_ORIGINAL_BUCKET`. The API checks versioning at startup. Its role needs bucket-level `s3:GetBucketVersioning` and `s3:ListBucket` for missing-object detection. On the quarantine object prefixes it needs `s3:PutObject`, `s3:GetObject`, `s3:GetObjectVersion`, `s3:ListMultipartUploadParts`, and `s3:AbortMultipartUpload`. SSE-KMS deployments also need the appropriate KMS permissions for multipart and checksum reads. [S3 HeadObject permissions](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html)

Configure incomplete multipart expiration as a backstop. For browser clients, configure bucket CORS for approved origins and PUT. Allow the signed request headers and expose `ETag`. The LocalStack checks cover the control-plane flow. AWS signing, bucket policy, and CORS still require a sandbox contract test. [S3 conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) · [S3 checksums](https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html)
