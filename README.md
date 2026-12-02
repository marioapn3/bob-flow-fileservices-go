# Blob Flow

Blob Flow accepts authenticated direct S3 uploads and processes image previews and video posters in separate workers. It records the exact source version, delivers authorized derivatives, and recovers interrupted work through PostgreSQL and RabbitMQ.

## Run locally

Install Docker with Compose, Make, OpenSSL, and curl. Run these commands from the repository root.

```sh
make dev-key
docker compose up --build --wait --wait-timeout 120
make smoke
make integration
```

Compose defaults to PostgreSQL and also runs RabbitMQ, Redis, and versioned S3 buckets in LocalStack. Schema and broker setup run before the workers start. Local user and service JWT private keys stay in `.local/` and Compose mounts their public keys. The integration suite uploads directly to the emulator over port 4566.

To run MongoDB, use the Compose overlay on its own local stack.

```sh
make dev-key
docker compose -p blob-flow-mongo -f compose.yaml -f compose.mongo.yaml up --build --wait --wait-timeout 120
make smoke integration-mongo
```

The MongoDB overlay initializes a replica set and installs its collections and indexes. The two stacks use the same API and S3 host ports. [Database configuration and schema setup](docs/DATABASES.md)

| Endpoint | Behavior |
| --- | --- |
| `http://127.0.0.1:8080/health/live` | Reports that the HTTP process is running |
| `http://127.0.0.1:8080/health/ready` | Reports readiness when the runtime role can query the file metadata schema |
| `http://127.0.0.1:8081/metrics` | Serves Prometheus request, Go runtime, and process metrics on the separate listener |

The `/v1` route group requires an RS256 Bearer token with the configured issuer and audience, an expiration, and a subject. [OpenAPI specification](api/openapi.yaml) · [Direct upload protocol](docs/DIRECT_UPLOADS.md) · [Access and NestJS integration](docs/ACCESS.md)

Stop the stack with its original Compose project and file options followed by `down`. This removes the disposable S3 emulator and preserves database volumes. `down --volumes` also discards the local database and broker data.

## Develop with Go

```sh
make check nestjs-check
```

The Go version in `go.mod` matches CI and the Docker builder. `make nestjs-check` uses Node 22. For a native run, export the settings in [.env.example](.env.example), set `DATABASE_URL` and `REDIS_URL` to your local services, and run `go run ./cmd/api`. For a native run against LocalStack, set both `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` to `test`. The API reads environment variables directly.

For a separately provisioned database, create the `blob_runtime` role before running migrations. Grant role membership to the dedicated API login. Run Goose under the schema owner and use the API login in `DATABASE_URL`. The Compose passwords and signing key are for local development.

See the [phase-by-phase validation](docs/VALIDATION.md), [operations runbook](docs/runbooks/OPERATIONS.md), and [implementation plan](docs/FILE_SERVICE_IMPLEMENTATION_PLAN.md).
