# File Service — Architecture & Implementation Plan

**Status:** Proposed / ready for engineering review  
**Target:** Media platform, designed for a path toward 10 million registered users  
**Architecture:** Domain-oriented Pragmatic 3-Layer (Handler → Service → Repository), evolving incrementally toward Hexagonal / Clean Architecture  
**Runtime:** Go | **Storage:** AWS S3 | **Broker:** existing RabbitMQ | **Cache:** existing Redis | **Metadata:** PostgreSQL

---

## 1. Executive decision

Build a dedicated Go File Service in one repository with independently deployable API and media workers. Keep the existing NestJS backend responsible for business domains (chat, activity, profile, merchant, payment). Reuse existing infrastructure where capacity and fault isolation permit; do not introduce SQS, Kafka, Kubernetes, or a new Redis queue for the initial release.

The design optimizes three separate paths:

- **Control plane:** lightweight authenticated API, metadata, upload sessions, authorization, job orchestration.
- **Data plane:** clients upload directly to S3 and read through CloudFront (or signed S3 GET for restricted internal use). No media bytes pass through the public Go API in the normal flow.
- **Processing plane:** isolated workers validate input, generate image/video thumbnails, publish immutable derivatives and report state. Workers scale independently of API traffic.

Start with concrete services and small interfaces only where necessary; do not introduce a generic framework, base repository, dependency injection container, or a separate microservice for every domain. Add architectural boundaries as they become useful, without rewriting working features.

### 1.1 Scope

| In scope (first production release) | Out of scope (unless requirements change) |
|---|---|
| Direct single-part and resumable multipart uploads | Full video transcoding / HLS / adaptive bitrate |
| Image and video metadata, thumbnails, image previews | Arbitrary on-demand image transformations |
| Public and private media access | Global deduplication across users |
| Upload validation, quotas, retry, deletion and reconciliation | Multi-region active-active infrastructure |
| Integration with NestJS and existing RabbitMQ/Redis | KYC document processing in the general media pipeline |
| Metrics, logs, load tests, deployment and rollback | Exactly-once broker semantics |

KYC and other regulated documents need a separate security boundary, purpose-specific retention, access audit and legal review. Do not allow these documents into the general CDN delivery bucket by default.

### 1.2 Assumptions to validate

- 10M is registered users, not concurrent users. Initial sizing uses 1M DAU, 500k image and 50k video uploads per day as a hypothetical scenario.
- Existing RabbitMQ/Redis are accessible from the new service. Their actual versions, HA topology, capacity and business-critical workload are unknown.
- PostgreSQL is the proposed metadata store; use a service-owned database (or separate schema and restricted role initially) on an existing instance if headroom permits.
- Initial deployment uses Docker on existing infrastructure or dedicated worker hosts; orchestration and AWS region are not fixed until measurements and data residency needs are known.
- Product must confirm acceptable formats, retention, visibility, access revocation requirements, upload limits and thumbnail latency before production.

## 2. High-level architecture

```mermaid
flowchart TD
    C[Mobile / Web] -->|JWT, init / complete / status| GW[Existing API gateway]
    GW --> API[Go File API]
    GW --> CORE[Existing NestJS backend]
    CORE -->|Internal API / scoped authorization| API
    API --> DB[(PostgreSQL: files, sessions, jobs, outbox)]
    API -.->|Rate limits / optional cache| R[(Existing Redis)]
    API -->|Presign / verify / complete multipart| S3[(S3 private original bucket)]
    C -->|Direct binary PUT / multipart| S3
    DB --> O[Outbox dispatcher]
    O --> MQ[Existing RabbitMQ: media vhost]
    MQ --> IW[Image worker: libvips]
    MQ --> VW[Video worker: FFmpeg / FFprobe]
    MQ --> MW[Maintenance worker]
    IW -->|Read exact source version| S3
    VW -->|Read exact source version| S3
    IW --> D[(S3 delivery bucket)]
    VW --> D
    IW --> DB
    VW --> DB
    MW --> DB
    MW --> S3
    MW --> D
    D --> CDN[CloudFront + OAC]
    CDN -->|Public / signed delivery| C
    MQ -->|file.ready / file.failed| CORE
```

**Important:** S3 does not publish natively to RabbitMQ. Use client completion + transactional outbox as the default, with a bounded reconciliation job for missing callbacks. No SQS, Lambda or EventBridge is required in this design. An event bridge can be reconsidered if recovery latency or polling cost warrants it.

## 3. Technology decisions

| Component | Proposed choice | Reason / guardrail |
|---|---|---|
| Language | Go, supported stable release | Pin exact Go toolchain in CI and Docker; benchmark rather than assume a language speedup |
| HTTP | net/http + chi/v5 | Small dependency surface and standard middleware |
| SQL | pgx/v5 + sqlc (or handwritten typed SQL) | Explicit transactions and predictable queries; no generic ORM layer |
| Migrations | golang-migrate or Goose (choose one; default Goose) | Versioned SQL, compatible rollout |
| Object storage | AWS SDK for Go v2 | SigV4, presigning, multipart, bounded retries |
| Queue | rabbitmq/amqp091-go | Existing broker; explicit confirms, ACK and reconnect |
| Redis | redis/go-redis/v9 | Distributed rate limiter; optional short-lived metadata cache |
| Images | libvips via govips/v2 | Native resize/compression, bounded concurrency; CGO only in worker image |
| Videos | FFmpeg + FFprobe via os/exec | Frame extraction, metadata; no full transcode by default |
| Logging / tracing | log/slog + OpenTelemetry | Structured, correlated, sanitized logs |
| Metrics | Prometheus client + existing Grafana | API latency, queue age, job CPU and cost drivers |
| Test | Go testing, httptest, Testcontainers where practical | Real PostgreSQL/RabbitMQ integration and AWS sandbox contract tests |
| Deployment | Docker, existing CI/CD, Nginx/gateway | Separate images/limits; no compulsory new orchestrator |

Dependency examples are starting choices, not a claim that any particular version is the fastest or currently installed. Verify maintenance, security, compatibility (especially native codecs, ARM64 and CGO) and lock exact versions during bootstrap.

## 4. Architecture evolution: pragmatic first, clean when useful

### 4.1 Initial rules

- Organize by domain; keep handler, service and repository in the same domain package initially. Do not create global `handlers/`, `services/`, `repositories/` directories containing every feature.
- Handler owns transport concerns: HTTP/AMQP decoding, authentication context, input shape, response mapping. It never calls SQL, S3 or FFmpeg directly.
- Service owns use cases, policy, authorization, state transitions and transaction boundaries. It uses concrete repositories initially where appropriate and small consumer-owned interfaces for I/O that needs testing or replacement.
- Repository owns persistence and SQL. It never imports HTTP handlers or implements business workflow. Infrastructure adapters own external S3/RabbitMQ/Redis/media calls; these are not SQL repositories.
- Use `context.Context` throughout I/O, explicit dependencies via constructors and typed errors. Pass business entities rather than HTTP DTOs or AWS SDK structs through service boundaries.
- Avoid cycles: cross-domain interactions through explicit service contracts. No direct modification of another domain's private tables from arbitrary handlers.
- Only composition roots in `cmd/` construct concrete infrastructure. No global mutable clients or hidden service locator.

```mermaid
flowchart LR
    H[Handler / consumer] --> S[Domain service / use case]
    S --> P[Repository / small I/O interface]
    P --> I[Concrete infrastructure]
    I --> X[(PostgreSQL / S3 / RabbitMQ / Redis)]
```

The initial package layout intentionally allows pragmatic concrete dependency usage. A domain package may contain its concrete repository and service together. It is not necessary to claim full dependency inversion on day one.

### 4.2 Initial repository structure

```text
blob-flow/
├── cmd/
│   ├── api/main.go
│   ├── image-worker/main.go
│   ├── video-worker/main.go
│   └── maintenance-worker/main.go  # outbox + reconciliation + cleanup loops
├── internal/
│   ├── file/                       # owner of file metadata and lifecycle
│   │   ├── model.go
│   │   ├── errors.go
│   │   ├── handler.go
│   │   ├── service.go
│   │   ├── repository.go
│   │   └── service_test.go
│   ├── upload/                     # init, presign, multipart, completion
│   │   ├── model.go
│   │   ├── handler.go
│   │   ├── service.go
│   │   ├── repository.go
│   │   └── ports.go                # narrow storage / completion transaction contracts
│   ├── media/                      # job lifecycle and processing profiles
│   │   ├── model.go
│   │   ├── consumer.go
│   │   ├── service.go
│   │   ├── repository.go
│   │   ├── ports.go
│   │   └── profile.go
│   ├── access/                     # access grants and delivery URLs
│   │   ├── handler.go
│   │   ├── service.go
│   │   └── policy.go
│   ├── outbox/
│   │   ├── dispatcher.go
│   │   └── repository.go
│   ├── maintenance/                # reconcile pending sessions, retries, deletions
│   │   └── service.go
│   ├── platform/
│   │   ├── postgres/
│   │   ├── s3/
│   │   ├── cloudfront/
│   │   ├── rabbitmq/
│   │   ├── redis/
│   │   ├── libvips/
│   │   ├── ffmpeg/
│   │   ├── auth/
│   │   ├── config/
│   │   └── telemetry/
│   └── transport/http/             # router, common middleware and error mapping
├── api/openapi.yaml
├── migrations/
├── tests/{integration,contract,load,fixtures}/
├── deployments/{docker,compose,ci}/
├── docs/{adr,runbooks}/
├── .env.example
├── go.mod
├── go.sum
├── Makefile
└── README.md
```

`maintenance-worker` is deliberately a single binary initially. Split the outbox dispatcher into its own process only when its SLO, failure isolation or scaling justifies it. Image and video workers are separate from day one.

### 4.3 Example boundary (illustrative Go, not a complete implementation)

```go
// internal/upload/ports.go — interfaces owned by the calling use case.
package upload

import "context"

type ObjectStore interface {
    Head(ctx context.Context, key, version string) (ObjectInfo, error)
}

type CompletionStore interface {
    // Atomically transitions file/session, creates job and writes outbox event.
    // Must be idempotent under concurrent completion calls.
    CompleteAndEnqueue(ctx context.Context, input Completion) (Result, error)
}

type Service struct {
    objects ObjectStore
    store   CompletionStore
}

func NewService(objects ObjectStore, store CompletionStore) *Service {
    return &Service{objects: objects, store: store}
}
```

`ObjectInfo`, `Completion` and `Result` are use-case-specific types to be implemented. The `CompleteAndEnqueue` contract demonstrates an atomic persistence boundary; actual service code must authorize, validate object evidence and decide the permitted transition before calling it. Do not hold a DB transaction open while calling S3 or RabbitMQ.

### 4.4 Evolution to Hexagonal / Clean Architecture

Refactor per domain, not through a big-bang rewrite. Once domains have stable use cases, multiple adapters or significant policy complexity, extract pure entities and application ports. Existing HTTP paths, SQL tables, event schema and behavior remain stable.

```text
internal/
├── upload/
│   ├── domain/                  # entities, value objects, invariants; stdlib only
│   ├── application/             # use cases, input/output ports
│   │   ├── complete.go
│   │   └── ports.go
│   └── adapter/
│       ├── inbound/http/
│       └── outbound/postgres/
├── media/
│   ├── domain/
│   ├── application/
│   └── adapter/
│       ├── inbound/amqp/
│       └── outbound/postgres/
└── platform/                    # reusable SDK/client initialization and technical primitives
```

```mermaid
flowchart LR
    HTTP[HTTP adapter] --> APP[Application use cases]
    AMQP[AMQP adapter] --> APP
    APP --> DOM[Pure domain]
    APP --> PORT[Outbound ports]
    PG[PostgreSQL adapter] -. implements .-> PORT
    S3[S3 adapter] -. implements .-> PORT
    MEDIA[Media engine adapter] -. implements .-> PORT
```

Dependency rule in target layout: `adapter -> application -> domain`; application defines outbound ports; adapters implement them. Composition roots wire adapters at runtime. Domain never imports HTTP, SQL, Redis, AMQP or AWS SDK. Reuse platform clients, not business logic. Move one use case at a time with characterization tests and import-boundary checks in CI.

| Stage | Action | Trigger / exit condition |
|---|---|---|
| A | Domain-first 3-layer, explicit services and typed SQL | MVP stable and independently testable |
| B | Narrow outbound interfaces for storage, transactions and media engines | Need deterministic unit testing or multiple adapters |
| C | Extract pure domain and application packages for upload/media first | Policy growth or dependencies obscure use cases |
| D | Move transport/persistence into adapters and enforce inward imports | Stable contracts and integration tests; no feature regression |

Do not create a `usecase` layer that merely forwards to `service`, nor a separate `domain` entity identical to every SQL row unless the distinction has value.

## 5. Ownership and data model

File Service owns upload sessions, object identity, processing jobs, file variants and physical deletion. NestJS owns chat membership, posts, profile and merchant business authorization. Reference files using opaque UUID (UUIDv7 if supported consistently) rather than storage URLs. IDs are not authorization.

| Table | Key columns / constraints |
|---|---|
| `files` | id, owner_id, tenant_id (if applicable), purpose, visibility, status, source_bucket/key/version, declared/actual MIME and size, checksum algorithm/value/type, width/height/duration, created_at, updated_at, deleted_at; unique source key |
| `upload_sessions` | id, file_id, mode, multipart_upload_id, expected_size/checksum, expires_at, state, idempotency_key; unique owner + idempotency key; one active session per file |
| `file_variants` | file_id, source_version, profile_version, variant, object_key, mime, size, width/height; unique file + source version + profile version + variant |
| `media_jobs` | id, file_id, source_version, profile_version, job_type, status, attempt, available_at, lease_token, lease_until, last_error; unique logical job identity |
| `outbox_events` | id, aggregate_id, event_type, payload JSONB, available_at, attempts, lease_until, published_at; unique event identity; index unpublished due events |
| `file_bindings` | file_id, owning_service, resource_type, resource_id, state; unique binding; use for durable attachment and deletion protection |

Use DB check constraints, foreign keys and conditional updates. Index owner/created_at, pending sessions/expires_at, due jobs and unpublished outbox events. Use keyset pagination; no unbounded offset scans. Partition high-churn job/outbox tables only after measuring growth and retention; keep uniqueness requirements in mind before selecting partition keys. Separate migration credentials from runtime credentials.

### Lifecycle

```mermaid
stateDiagram-v2
    [*] --> PENDING_UPLOAD
    PENDING_UPLOAD --> UPLOADED: verified completion
    PENDING_UPLOAD --> EXPIRED: session expired / absent object
    PENDING_UPLOAD --> REJECTED: invalid size / checksum
    UPLOADED --> PROCESSING: job claimed
    PROCESSING --> READY: required outputs committed
    PROCESSING --> REJECTED: invalid or unsafe content
    PROCESSING --> FAILED: retry budget exhausted
    FAILED --> PROCESSING: controlled retry / new job generation
    READY --> DELETING: authorized removal
    FAILED --> DELETING
    REJECTED --> DELETING
    EXPIRED --> DELETING
    DELETING --> DELETED: all tracked objects removed
```

Processing retry timing is represented by the job state (`QUEUED`, `RUNNING`, `RETRY_WAIT`, `SUCCEEDED`, `DEAD`, `CANCELLED`), not a separate public file state for every attempt. All transitions are compare-and-set operations. `READY` means the current processing profile's required variants and any approved downloadable original are committed. Never make raw quarantine objects downloadable before validation.

## 6. API contract (v1)

| Method | Endpoint | Responsibility |
|---|---|---|
| POST | `/v1/files/uploads` | Create upload session and return PUT or multipart instructions |
| POST | `/v1/files/{id}/parts` | Sign a bounded batch of multipart part numbers |
| POST | `/v1/files/{id}/complete` | Verify single upload or finalize multipart; enqueue durably |
| POST | `/v1/files/{id}/abort` | Abort pending session / multipart upload |
| GET | `/v1/files/{id}` | Authorized metadata/status read |
| POST | `/v1/files/batch` | Bounded authorized metadata lookup, e.g. at most 100 IDs |
| POST | `/v1/files/{id}/access` | Mint scoped, short-lived delivery access |
| DELETE | `/v1/files/{id}` | Initiate authorized removal; enforce binding and retention rules |
| POST | `/internal/v1/files/{id}/bindings` | Idempotent bind to resource (trusted service only) |
| DELETE | `/internal/v1/files/{id}/bindings/{bindingId}` | Release binding (trusted service only) |
| GET | `/health/live`, `/health/ready`, `/metrics` | Operational endpoints; metrics private |

Use Bearer JWT for client APIs, explicit service credentials/mTLS as appropriate for internal APIs, `Idempotency-Key` for init and mutation retry, and uniform error objects (`code`, `message`, `requestId`). Authorization on every lookup, not merely upload creation. Reject idempotency-key reuse with different request payloads. Suggested HTTP status: 201 init, 202 complete/delete, 200 replay/read, 409 conflicting state/key, 413 size limit, 429 rate limit, 503 dependency unavailable. No sensitive metadata in error responses.

### 6.1 Initialize

```http
POST /v1/files/uploads
Authorization: Bearer <token>
Idempotency-Key: 6b37a7e2-22b1-4eb3-8f57-308d1b69b101
Content-Type: application/json
```

```json
{
  "filename": "photo.jpg",
  "contentType": "image/jpeg",
  "sizeBytes": 2097152,
  "purpose": "chat_attachment",
  "checksum": {"algorithm": "SHA256", "value": "<base64-checksum>"}
}
```

```json
{
  "fileId": "<uuid>",
  "sessionId": "<uuid>",
  "status": "PENDING_UPLOAD",
  "upload": {
    "method": "PUT",
    "url": "<presigned-s3-url>",
    "headers": {"Content-Type": "image/jpeg", "If-None-Match": "*", "x-amz-checksum-sha256": "<base64-checksum>"},
    "expiresInSeconds": 300
  }
}
```

The sample shows signed required headers; clients must send them exactly. Sign appropriate size/checksum constraints when supported by the selected upload method/client. A PUT presign alone is not a general size-range policy; use presigned POST where policy-enforced `content-length-range` is required, and still verify actual bytes at completion. Verify browser CORS and mobile SDK support for required headers. Never trust user MIME, file extension, size or checksum as proof of safe content.

### 6.2 Complete

```json
{"sessionId":"<uuid>"}
```

For multipart, submit ordered `{partNumber, etag, checksum}` entries as required by the selected checksum mode; server verifies the manifest and calls `CompleteMultipartUpload`. The client never receives authority to finalize arbitrary object keys.

```json
{"fileId":"<uuid>","status":"UPLOADED","statusUrl":"/v1/files/<uuid>"}
```

Return success once the verified object and job/outbox transaction are committed, not when thumbnails are ready. Client may poll status with exponential backoff or use existing notification infrastructure; do not introduce WebSockets solely for media completion.

### 6.3 Ready response

```json
{
  "id": "<uuid>",
  "status": "READY",
  "type": "image",
  "width": 1920,
  "height": 1080,
  "variants": [
    {"name":"thumb","width":256,"height":144,"contentType":"image/webp","sizeBytes":18000},
    {"name":"display","width":1440,"height":810,"contentType":"image/webp","sizeBytes":240000}
  ]
}
```

Separate metadata from signed URL issuance to avoid persisting expiring tokens or returning private URLs to unauthorized callers.

## 7. Upload and reliable job dispatch

```mermaid
sequenceDiagram
    participant C as Client
    participant A as File API
    participant S as S3
    participant D as PostgreSQL
    participant O as Outbox dispatcher
    participant Q as RabbitMQ
    participant W as Media worker
    C->>A: Init + idempotency key
    A->>D: Create file + upload session
    A-->>C: Presigned URL / multipart instructions
    C->>S: Direct upload
    C->>A: Complete (retryable)
    A->>S: Verify HEAD / finalize multipart
    A->>D: Atomic transition + job + outbox
    A-->>C: 202 UPLOADED
    O->>D: Claim due outbox records
    O->>Q: Persistent publish + mandatory + confirm
    Q-->>O: Confirm / return handling
    O->>D: Mark published
    Q->>W: Deliver job ID
    W->>D: Claim job lease
    W->>S: Read pinned object; write derivatives
    W->>D: Commit variants + READY + ready event
    W->>Q: Manual ACK
```

### 7.1 Direct upload policy

- Initial defaults (configurable per purpose): single PUT up to 20 MiB; multipart for larger files; 8–16 MiB parts, 3–4 concurrent parts per client; bounded total part count. Example limits: image 20 MiB, video 250 MiB / 10 minutes / 4K, subject to product approval and benchmark.
- Enable bucket versioning for original objects and pin the verified `VersionId` in job records. Require create-only conditional writes (`If-None-Match: *`) for supported PUT and multipart completion paths. If POST is used, use a unique key, version pinning and expiry cleanup rather than assume POST supports the same header semantics.
- Use checksum algorithms deliberately: distinguish full-object vs composite multipart checksums and do not treat ETag as universal MD5. HEAD with checksum mode as appropriate; verify encryption permissions. Use unique immutable source keys, exact verified version and actual size.
- Sign only server-generated keys. URL expiration and session expiration are separate; allow bounded refresh while session remains valid. Do not log URLs, auth tokens or raw checksum-sensitive headers.
- If S3 multipart initialization succeeds but DB persistence fails, abort when possible; lifecycle cleanup is a backstop. If completion succeeded but its response was lost, reconcile by inspecting the exact key/version and session evidence before creating a job.

### 7.2 Completion and transactional outbox

1. Authenticate and load session, check owner, permitted state and expiry.
2. Obtain verified S3 object evidence outside the DB transaction (server completes multipart if applicable).
3. In a short transaction, conditionally transition file/session, save source identity, insert uniquely keyed job and outbox event. Concurrent callers must converge to the same result.
4. Dispatcher claims due events using a bounded batch and lease (`FOR UPDATE SKIP LOCKED` for short claim transaction); publish outside transaction. Use persistent messages, mandatory publish/returned-message handling and publisher confirms. A confirm by itself is not proof that an unroutable message reached a queue.
5. Only mark published after successful routing/confirm. Crash after confirm but before DB mark can duplicate messages; consumers must tolerate it.
6. If RabbitMQ is unavailable, keep outbox pending and retry with backoff. Apply backlog/admission limits to protect database and disk; never silently drop accepted jobs.

### 7.3 Missing callback and reconciliation

Use indexed pending sessions with a `next_check_at`/expiry cursor, bounded batches, jitter and a global HEAD request budget. Reconcile only due sessions, not every object in the bucket. If a completed object matches expected session evidence, use the same idempotent completion transaction. If absent, back off; once expired with a race-safe grace period, expire and clean up. Never delete an object solely because a client did not send a callback if it is already attached or processing.

Multipart parts that were uploaded but never completed cannot be assumed to be a valid final file. Abort expired multipart uploads. Use an S3 lifecycle rule for incomplete multipart uploads as a backstop; inspect orphan objects with inventory or bounded scans as needed. Track recovery latency and HEAD charges. Reconciliation is not instantaneous and client callback remains the fast path.

## 8. RabbitMQ and job semantics

Use existing broker initially, with `/media` vhost, scoped credentials and independent queues. Logical vhost isolation is not resource isolation. If existing payment/wallet workloads are at risk, use a dedicated media broker or worker host before production; the small SQS cost would be preferable to risking financial availability if capacity is insufficient.

```text
exchange media.commands (direct, durable)
  media.image.process.v1  -> media.image.q
  media.video.process.v1  -> media.video.q
  media.file.delete.v1    -> media.delete.q
exchange media.events (topic, durable)
  media.file.ready.v1     -> consumers' independent queues
  media.file.failed.v1    -> consumers' independent queues
  media.file.deleted.v1   -> consumers' independent queues
exchange media.dead (direct, durable)
  -> media.image.dlq / media.video.dlq / media.delete.dlq
```

Prefer quorum queues for durable HA if broker version/topology supports them (normally three nodes across failure domains). A single-node broker is not HA. Confirm capacity and queue type compatibility with the existing operators. Provision topology through controlled deployment rather than letting every worker mutate production policy.

```json
{
  "schemaVersion": 1,
  "eventId": "<uuid>",
  "jobId": "<uuid>",
  "fileId": "<uuid>",
  "sourceVersion": "<s3-version-id>",
  "profileVersion": 1,
  "traceId": "<trace-id>"
}
```

Messages carry identifiers, not file bytes, secrets or presigned URLs. Workers resolve trusted object identity from DB. Contract versions change additively when possible.

### 8.1 Worker correctness

- Use manual ACK, bounded prefetch matched to actual worker slots (initial image 2–4, video 1–2, tune via tests). Graceful shutdown stops consuming, finishes or relinquishes leased jobs, and closes channel so unacked deliveries can be redelivered.
- Claim job atomically with a lease token and expiry. Renew lease during long work. Check current file generation/state before publishing results; deletion or a superseded generation must prevent resurrection.
- Use deterministic logical variant identity but write attempt-scoped immutable object keys (lease token/job attempt) to prevent a stale worker overwriting a winner's published output. Commit only the winning attempt's keys with a lease-token compare-and-set. Cleanup abandoned objects later.
- On success, commit variants, file state and downstream outbox event in one transaction; ACK only after commit. Redelivery of a terminal job is a no-op and ACK.
- If another worker holds a valid lease, avoid hot-loop requeue; ACK the duplicate only because a DB lease recovery loop guarantees that stale running jobs are rescheduled. Expired leases are reclaimed by maintenance, not solely by broker redelivery.
- Classify errors: permanent (unsupported/corrupt/unsafe input), transient (S3/network/DB/broker failures), exhausted (operator attention). Permanent invalid media becomes REJECTED without expensive retry.

### 8.2 Retry and DLQ

Choose **DB-backed retry schedule + transactional outbox** initially to avoid RabbitMQ delay plugins and duplicate retry mechanisms. A worker persists `RETRY_WAIT`, increments the attempt counter, sets `available_at` (e.g. 10s, 1m, 5m, 15m plus jitter; configurable maximum five total attempts) and inserts a due outbox event atomically, then ACKs. The dispatcher publishes only due events. Recovery for expired leases uses the same bounded mechanism. If DB commit fails, do not ACK; pause consumption / reconnect with backoff to avoid tight redelivery loops.

After the retry budget, mark DEAD/FAILED and emit a terminal event and DLQ diagnostic through the outbox; operators replay via an audited command, not a blind queue shovel. Broker DLQ handles poison/unparseable messages and delivery limits separately. Configure broker at-least-once dead-lettering where supported/needed; default dead-letter transfer semantics vary. Alert on DLQ depth and oldest job age. Do not claim exactly-once processing.

## 9. Media processing

### 9.1 Profiles (initial proposal)

| Profile | Required output | Notes |
|---|---|---|
| `avatar_v1` | 128px square, 512px square WebP | Crop policy explicit; never upscale |
| `chat_image_v1` | 256px, 1440px max edge WebP | Preserve aspect ratio |
| `feed_image_v1` | 256px, 720px, 1440px max edge WebP | Quality defaults 70/75/80 |
| `chat_video_v1` | 320px and 720px poster WebP | One extracted frame, resize with libvips |

Product must choose crop behavior and whether transparent images, animated GIF/WebP, HEIC, HDR and unusual video codecs are supported. Default supported set should be conservative (JPEG/PNG/WebP, MP4/MOV with tested codecs); reject unsupported formats rather than silently degrade. Do not generate every variant for every upload. Profile versions are immutable once released.

### 9.2 Image worker

1. Fetch exact object version with bounded size into a controlled temp location or bounded stream. Avoid unbounded `io.ReadAll` and base64.
2. Sniff actual content and inspect dimensions before full decode. Enforce compressed size, decoded pixel limit (e.g. 40MP), format allowlist, frame count and total processing time.
3. Apply EXIF orientation, normalize color as needed, remove sensitive metadata, preserve appropriate transparency and resize without upscaling. Generate required variants with libvips. Close/release native image references explicitly.
4. Upload variants with correct MIME, cache policy, checksums and attempt-scoped keys; commit manifest only when all required variants exist.
5. Always clean temp files, including error paths. Cap native libvips threads and caches; measure actual RSS including CGO (Go heap metrics alone are insufficient).

### 9.3 Video worker

1. Use a bounded local file download initially for reliable seeking and strict protocol restrictions. Allocate per-job scratch quotas. Later benchmark range-based reads for large files; do not assume arbitrary input containers can be processed without downloading most of the object.
2. FFprobe metadata with timeout, constrained probe size and analyzed duration. Validate actual container, codec, duration, dimensions, frame rate and stream count. Ignore attached cover art unless intentionally supported.
3. Select an early representative timestamp, bounded by duration (e.g. min(2s, duration/3)); fall back to first decodable frame for short/problematic files. Extract one frame, no audio, and resize variants with libvips. Benchmark more advanced representative frame sampling only if quality requires it.
4. Run FFmpeg via `exec.CommandContext` with fixed arguments and generated local paths; never concatenate user input into shell commands. Bound process lifetime, threads, output size and stderr. Ensure process termination on timeout; restrict protocols and disable unnecessary network access.

Illustrative command (timestamp and limits calculated by service):

```bash
ffmpeg -nostdin -hide_banner -loglevel error \
  -protocol_whitelist file,pipe -threads 2 -ss 2 \
  -i /work/input.mp4 -map 0:V:0 -an -sn -dn \
  -frames:v 1 -vf 'scale=720:720:force_original_aspect_ratio=decrease:force_divisible_by=2' \
  -threads 1 -y /work/frame.png
```

This is a starting command for the tested FFmpeg build, not a universal codec guarantee. The worker must avoid upscaling small videos, account for rotation/SAR, and test failures and malformed input. No GPU or MediaConvert for thumbnail-only workloads unless measured benefits justify cost.

### 9.4 Validated original delivery

Quarantine originals remain private. When product requires a downloadable/playable original, publish an approved immutable copy into the delivery bucket after validation/scanning (or design a separately authorized approved-source origin). Thumbnail-only validation does not guarantee arbitrary content is safe. Original video playback is limited to client-supported codecs; thumbnails do not make video universally playable. Decide copy vs approved origin and its additional storage cost before rollout.

## 10. S3 and CDN design

```text
<env>-media-original/             # private, versioned, quarantine
  image/YYYY/MM/DD/<fileId>/original
  video/YYYY/MM/DD/<fileId>/original
<env>-media-delivery/             # private origin, CloudFront OAC
  public/<fileId>/<profileVersion>/<attemptId>/thumb.webp
  private/<fileId>/<profileVersion>/<attemptId>/poster.webp
  private/<fileId>/approved/<generation>/original.mp4
```

- Block public access on both buckets. CloudFront OAC grants only necessary reads from delivery bucket. Separate cache behaviors and authorization policies for public/private prefixes; no client direct read of quarantine. Use TLS and encryption at rest (SSE-S3 or SSE-KMS per risk requirements and cost).
- Use immutable versioned keys, cache headers for public variants, short-lived signed URL/cookie for private variants after authorization. Do not include per-user auth values in a shared cache key unless required; verify CloudFront signature enforcement before cache delivery. Private access expiry defines a revocation window; immediate revocation needs a stronger strategy (short TTL, edge authorization or a no-cache protected path).
- Deletion must account for CDN copies, already-issued URLs and previously cached public content. Define invalidation for urgent takedowns. Never promise immediate revocation of already downloaded media.
- Configure CORS narrowly for web clients; direct S3 uploads bypass gateway WAF. Enforce quota/admission at URL issuance and verification, use short-lived narrowly scoped grants, and monitor abuse.
- Lifecycle: abort incomplete multipart after an agreed interval (e.g. 1–3 days); expire orphan staging/noncurrent versions only after safe grace and retention rules. Never blanket-expire live original sources. Evaluate IA/Intelligent-Tiering/Glacier for cold large originals after analyzing retrieval costs and min-duration charges. Keep frequently read small variants in Standard initially.
- Worker network: benchmark hosting location relative to S3 region; use S3 gateway VPC endpoint if in AWS VPC. Outside AWS, account for S3 egress to workers and network reliability. Direct S3 upload does not eliminate processing download costs.

## 11. Access control and integration with NestJS

JWT verification must validate signature, issuer, audience, expiry and permitted algorithms; consume owner/tenant identity from trusted claims, never body fields. Public/private classification derives from authorized purpose and business policy, not user preference alone. Use dedicated credentials per API/worker/maintenance with least privilege; API should not have unrestricted bucket deletion rights.

The existing backend remains authority for chat membership, activity visibility and merchant roles. Owner-only access is insufficient for shared chat attachments. For private delivery, use a scoped trusted service grant or explicit authorization callback from the business domain; fail closed on missing authorization. Cache policy decisions only with bounded TTL and a defined revocation strategy.

### Attachment saga

1. NestJS validates resource permissions and checks that file is owned/usable for this purpose. For first release, only bind READY files; pending attachment UI is a later product feature.
2. Persist business record with `fileId` and a durable pending-binding operation (business outbox or equivalent). Use an idempotent internal binding API; do not expose the record as usable before binding is confirmed. Handle failure by retry/compensation.
3. File Service checks file status and deletion guard in the binding transaction. Owner deletion conflicts with active bindings unless owning domain explicitly authorizes removal. A reconciliation process repairs interrupted binding operations; do not rely on cross-database atomicity.
4. NestJS requests authorized delivery URLs for a viewer, or issues a tightly scoped grant consumed by File Service. Batch list/chat hydration to avoid N+1 calls. Store `fileId`, not signed URLs, as the durable reference.
5. On business deletion, release binding idempotently; physical cleanup follows retention and authorization rules.

Events (`media.file.ready.v1`, `.failed.v1`, `.deleted.v1`) include `eventId`, `fileId`, status, source/profile generation, timestamp and trace correlation, no secrets. Business consumers must deduplicate events and tolerate out-of-order delivery.

### Legacy migration

Inventory existing file keys, URL shapes, consumers, ownership and visibility. Introduce the new upload API behind a feature flag for one domain (e.g. avatar or chat image) first. Keep legacy reads working. Import metadata for existing objects using a bounded background migration if needed; do not copy all media by default. Validate existing private/public access before assigning new CDN URLs. Roll back new upload routing without losing new `fileId` references; both read paths must coexist until migration acceptance. Never delete old data before verified mapping, retention review and rollback expiry.

## 12. Redis and abuse protection

Reuse existing Redis for distributed rate limiting and optional metadata/status cache. Use atomic Lua or equivalent operations for token bucket counters with TTL. Database remains authoritative for ownership, lifecycle, quota reservation and job idempotency. Use per-owner/purpose quotas and bounded outstanding sessions to constrain abuse; reconcile reservations against actual committed sizes. Do not use Redis locks as the sole correctness mechanism. Define failure behavior: fail closed or conservative local limits for upload issuance if distributed limits unavailable; metadata cache miss falls back to DB with bounded concurrency. No persistent queue in Redis.

Avoid sharing critical payment cache capacity without checking memory/eviction policy and latency. Key prefixes are not physical isolation.

## 13. Capacity and cost model

| Metric | Scenario |
|---|---:|
| Image uploads/day | 500,000 × 2 MB |
| Video uploads/day | 50,000 × 20 MB |
| Jobs/day | 550,000 |
| Jobs/month (30 days) | 16.5M |
| Average jobs/s | 6.37 |
| Peak jobs/s (10× average) | 63.66 |
| Original growth/day | 2 TB |
| Original growth/month | 60 TB |
| Peak upload throughput (10×) | ~1.85 Gbps, directly to S3 |
| Original growth/year (365 days) | ~730 TB before cleanup |

With illustrative 0.3 CPU-seconds/image, 2 CPU-seconds/video, 70% utilization target and the above 10× peak: image ~25 vCPU, video ~17 vCPU, total ~42 vCPU. These are model inputs, not benchmark results. Measure p50/p95/p99 CPU time, wall time, native RSS, scratch usage, source GET bytes and output sizes on representative files. Do not provision 42 vCPU blindly.

Worker sizing formula: `ceil(peak_jobs_per_second × mean_cpu_seconds_per_job / target_utilization)`. Also calculate queue wait budget and memory per concurrent job. For capacity recovery: desired processing rate = incoming rate + backlog / target drain time. Scale from oldest queue/job age, backlog, measured throughput and headroom, not CPU alone. Autoscaling needs orchestration support; with Docker-only deployment, use controlled replica changes until automation exists.

### Cost priorities

1. Media delivery bytes: purpose-specific variants, efficient formats, CloudFront cache and client cache.
2. Storage growth: retention, orphan cleanup, validated-original duplication, version lifecycle and unused variants.
3. Worker compute: native engines, bounded concurrency, measured worker placement, ARM64 vs x86 benchmark, Spot only for retry-safe workloads if applicable.
4. S3 request overhead: bounded HEAD reconciliation, multipart part sizing, cache hit rate and avoid redundant copy/GET.
5. Broker cost: existing RabbitMQ has no AWS SQS per-request bill, but replication, disk, RAM, maintenance and incremental capacity are not free.

Budget formula: S3 storage by class + S3 requests (PUT/GET/HEAD/multipart) + CloudFront bytes/requests + worker compute/network + database/broker/cache capacity + logging/metrics/security. Price actual region and plans with AWS pricing calculator after measuring. Do not estimate monthly spend from registered users alone.

## 14. Reliability, security and operations

| Risk | Mandatory control |
|---|---|
| File overwrite or stale processing | Immutable identity, pinned version, conditional writes, lease fencing |
| Duplicate events / process crash | Transactional outbox, unique job keys, idempotent state transitions |
| Outage / retry storm | Bounded retries, circuit breakers, jitter, queue/backlog admission controls |
| Malicious media / decompression bomb | Allowlist, file signature and parser validation, pixel/frame/time limits, sandbox, scanning per risk |
| Unauthorized file access | Service/domain authorization, scoped signing, private bucket, audit |
| Resource exhaustion | Non-root workers, CPU/RAM/PID/scratch limits, no shell injection, patched codecs |
| Business service degradation | Worker resource limits, separate pools; broker/db/Redis headroom and isolation |
| Leaked secrets | Runtime IAM roles where possible, secret manager, sanitized logs, credential rotation |
| Accidental deletion | Binding and retention guard, fenced delete job, exact-version removal and backup policy |

Set read-only root filesystem with bounded writable scratch for media workers; minimize native packages and privileges; isolate untrusted decoding from API and critical payment workloads. Malware scanning and moderation policy must be approved for supported file types and public distribution before production; file signature alone is not malware detection. Scan containers/dependencies and generate SBOM in CI.

Deletion: mark DELETING atomically, revoke new access and prevent new bindings/READY commits. Use asynchronous deletion of tracked source versions, published variants and abandoned attempts, retry safely, and mark DELETED only after required cleanup is verified. Use exact version deletion for versioned objects, not just creation of delete markers. Account for retention holds and CDN invalidation. A periodic orphan sweep covers objects written by a stale worker after cleanup started.

### 14.1 SLO proposals

| Metric | Initial target to validate |
|---|---|
| API availability | 99.95% (requires HA deployment) |
| Init upload API p95 | <150 ms excluding client transfer |
| Image thumbnail readiness p95 | <3 seconds after verified completion |
| Video thumbnail readiness p95 | <10 seconds after verified completion, supported input profile |
| Valid media processing success | >=99.9% over agreed observation window |
| Stuck job / DLQ alert | <5 minutes |
| Missing callback recovery | proposed <=15 minutes for completed objects, capacity permitting |

Define measurement windows, valid input population, exclusions and error budgets before enforcing. Callback-loss recovery is separate from fast-path thumbnail SLO. Single-host deployment cannot substantiate an HA target.

### 14.2 Observability and runbooks

Measure API request rate/error/latency, upload completion ratio, pending upload age, outbox age, queue ready/unacked/depth, publish returns/confirms, worker job age and duration by type, retry/dead count, source bytes, variant bytes, native RSS, scratch usage, CPU-seconds/job, CDN cache hit and delivery bytes. Use bounded metric labels; file IDs belong in sanitized logs/traces, not Prometheus labels. Link trace ID across API/outbox/worker.

Runbooks: broker outage, rising queue age, bad codec/decode crash, disk full, S3 access denial, DB saturation, Redis outage, orphan cleanup, DLQ investigation/replay, key rotation and urgent media takedown. Configure backup/PITR for metadata, restore drill, and object retention/version recovery aligned with legal requirements. Define RPO/RTO with business owners.

## 15. Deployment strategy

Build separate runtime images from one codebase. API and maintenance images have no FFmpeg/libvips runtime dependencies; image worker includes libvips; video worker includes FFmpeg/FFprobe and libvips if needed for final WebP encoding. Use multi-stage pinned builds, explicit architecture and health checks. Native dependencies may require CGO; do not force `CGO_ENABLED=0` in media builds. Pin container digests and validate codec support on target platform.

| Process | Initial baseline (load-test only) | Scaling |
|---|---|---|
| API | 2 replicas, 0.5 vCPU / 512 MiB each | RPS/latency/CPU; multiple hosts for HA |
| Image worker | 1–2 replicas, 2 vCPU / 2 GiB each | Queue age/backlog, native RSS |
| Video worker | 1–2 replicas, 2 vCPU / 4 GiB each | Queue age/backlog, scratch and CPU |
| Maintenance worker | 1 replica initially, 0.5–1 vCPU / 512 MiB–1 GiB | DB claims permit multiple replicas when needed |

For real fintech production, place heavy workers on separate hosts from wallet/payment when feasible; container limits alone do not isolate all disk/network contention. Reuse existing RabbitMQ/Redis/Postgres only after capacity review. Maintain separate service credentials, database migrations, vhost and deployment pipeline. CI: format/lint, Go unit tests, race tests where applicable, integration, build, scan, migration compatibility, UAT and canary deployment. Use expand/contract SQL migrations and roll back application independently of data migration.

## 16. Implementation roadmap

No calendar estimate without team size, existing repo review, infrastructure capacity or product decisions. Each phase is a reviewable milestone with acceptance gates.

| Phase | Deliverables | Acceptance gate |
|---|---|---|
| 0 — Discovery / ADR | Inspect existing auth, S3, CDN, RabbitMQ, Redis, SQL and CI; confirm scope and baseline metrics | Signed-off contracts, limits, retention, topology and cost assumptions |
| 1 — Bootstrap | Domain-first skeleton, configuration, Docker, migrations, health, auth middleware, observability | Local compose integration works; CI green; no native media deps in API |
| 2 — Direct upload | Init, presign, complete, multipart/abort, S3 validation, file metadata, idempotency | Client uploads direct; concurrent/replayed completion creates one logical job |
| 3 — Reliable pipeline | Outbox, RabbitMQ topology, worker claims, lease recovery, retry/DLQ | Broker/DB/worker crash tests show recovery without lost accepted jobs |
| 4 — Media engines | Image/video workers, profile config, safe validation, immutable outputs | Valid fixtures produce expected variants; malicious/corrupt fixtures rejected within limits |
| 5 — Access & integration | CloudFront policy, internal grants/bindings, batch lookup, NestJS integration | Private cross-user/tenant denial; shared chat authorized; delete/attach races covered |
| 6 — Maintenance & cost | Reconcile missing callbacks, orphan cleanup, version lifecycle, quotas, dashboards | Interrupted upload and cleanup recover; load test and cost model reviewed |
| 7 — Production rollout | UAT, canary one purpose, dual reads, rollback and runbooks | SLOs demonstrated for agreed workload; security and ops approval |
| 8 — Architectural evolution | Extract upload/media domain/application/adapter boundaries as needed | No API/event/schema regression; architecture import checks and tests pass |

### Suggested initial engineering tickets

- [ ] FS-01 ADR and existing infrastructure inventory; approve capacity/isolation plan.
- [ ] FS-02 Go scaffold, config validation, CI, Docker and local integration environment.
- [ ] FS-03 PostgreSQL migrations and domain repositories, lifecycle and idempotency constraints.
- [ ] FS-04 JWT/internal authentication, purpose profiles, rate limiter and quotas.
- [ ] FS-05 Presigned single upload, signed headers, verified completion.
- [ ] FS-06 Multipart session, part signing, completion, abort and expiry.
- [ ] FS-07 Transactional outbox and RabbitMQ publishing/consumer contracts.
- [ ] FS-08 Lease claims/fencing, retry schedule, DLQ and reconciliation.
- [ ] FS-09 Image validation, libvips variants and fixture tests.
- [ ] FS-10 FFprobe/FFmpeg thumbnail worker with resource sandbox.
- [ ] FS-11 S3 delivery policy, CloudFront OAC/signing, private authorization.
- [ ] FS-12 NestJS integration, binding saga, bulk metadata and event consumers.
- [ ] FS-13 Deletion, orphan sweep, multipart lifecycle and audit.
- [ ] FS-14 Metrics, alerts, backup/restore, load tests and cost measurement.
- [ ] FS-15 Security review, UAT canary, migration/rollback runbooks.
- [ ] FS-16 Extract clean architecture boundaries only against a justified ADR.

## 17. Test plan and Definition of Done

| Test level | Required coverage |
|---|---|
| Unit | State transitions, policy, key generation, retry classification, idempotency, dimension profiles |
| Integration | PostgreSQL transactions/unique constraints, parallel completion, outbox lease, RabbitMQ confirms/returns/ACK/reconnect |
| AWS contract | Signed headers/CORS, version pinning, conditional writes, multipart/checksums, CloudFront OAC/private behavior |
| Media fixtures | EXIF rotation, alpha, tiny image, oversized pixels, corrupt file, short/rotated video, unsupported codec, timeout |
| Failure injection | Kill API after S3 complete; kill dispatcher after publish; kill worker after output upload or DB commit; lease expiry; Redis/broker/S3/DB outage |
| Security | Cross-user/tenant ID access, purpose spoofing, forged MIME, URL replay/overwrite, resource bombs, attachment/deletion race, private CDN access |
| Load | API init/complete/status, upload clients, real media workers and shared broker/database under mixed business load |

Use k6 or equivalent for HTTP control-plane load, a separate representative media corpus for worker load, and a dedicated environment for S3/CloudFront tests. LocalStack/MinIO can aid development but are not proof of AWS signing, policy or CDN parity. Test at 1×, 3× and 10× average scenario, plus burst and sustained soak; deliberately halt workers and measure backlog drain. Compare critical existing business API p95/p99 before/after media load.

**Release is done when:** contracts and code reviewed; migrations repeatable; direct upload works without proxying bytes; all failure scenarios recover within agreed limits; private access and deletion controls pass; no unbounded retries/concurrency; dashboards and alerts active; runbooks/rollback tested; cost assumptions replaced by measured resource data; business traffic remains within its own SLOs.

## 18. Instructions for an implementing coding agent

Use this document as the proposed plan, not permission to rewrite the existing backend or deploy to production. Begin by inspecting the target repository (if any), existing auth contracts, infra and conventions; report gaps rather than invent credentials or live endpoints. Create a short ADR for material deviations. Implement Phase 1 first, then proceed through the gates in small reviewable changes. Do not implement all layers, features or deployment automation in one giant commit.

Keep API, SQL and event contracts explicit; add tests with each feature. Prefer boring solutions, typed errors, bounded concurrency and observable behavior. No SQS, Kafka, Redis job queue, Kubernetes, full video transcoding or additional microservices without an approved requirement. Never use production secrets or real private customer media in fixtures. Do not claim a performance target is met until a test has measured it.

## 19. Open decisions before production

- Actual upload/download volume, file-size and duration percentiles, peak multiplier, existing broker topology and headroom.
- Approved public/private purposes and chat membership revocation expectations; upload/retention quotas and deletion policy.
- Source checksum mode, client support for signed conditional headers, multipart resume support, original delivery copy vs approved origin.
- Required image/video codecs, moderation/scanning controls, native engine versions and deployment architecture.
- AWS region, worker placement, cost budget, HA/RPO/RTO and operational ownership.

## 20. Technical references

Official documentation / upstream projects, to recheck against pinned dependency versions during implementation:

- S3 presigned URLs: https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-presigned-url.html
- S3 conditional writes: https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html
- S3 multipart: https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpuoverview.html
- S3 checksums: https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html
- S3 HeadObject: https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html
- S3 POST policy: https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sigv4-HTTPPOSTConstructPolicy.html
- RabbitMQ publisher confirms / ACK: https://www.rabbitmq.com/docs/confirms
- RabbitMQ quorum queues: https://www.rabbitmq.com/docs/quorum-queues
- libvips: https://www.libvips.org/
- govips: https://github.com/davidbyttow/govips
- FFmpeg: https://ffmpeg.org/ffmpeg.html
- CloudFront private content: https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/PrivateContent.html

---

**Final decision:** one domain-oriented Go File Service repository, four independently deployable processes initially, existing RabbitMQ and Redis, service-owned PostgreSQL metadata, direct S3 upload, isolated libvips/FFmpeg workers, and a measured path to Hexagonal / Clean Architecture. Keep infrastructure simple without compromising correctness, security or the availability of critical business services.
