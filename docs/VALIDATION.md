# Roadmap validation

This report covers the disposable Compose environment with PostgreSQL, RabbitMQ, Redis, and LocalStack. Native media tools ran in the image and video worker containers.

| Phase | Local validation |
| --- | --- |
| 1. Bootstrap | Compose startup, Goose migrations, token verification, API health, and private metrics. |
| 2. Direct uploads | Single PUT, resumable multipart, checksum rejection, create-only writes, owner checks, abort, and ten repeated race-enabled runs of concurrent completion. SQL asserted that completion pinned the same version in the file, job, and outbox event. |
| 3. Reliable pipeline | Real RabbitMQ confirms and mandatory returns, duplicate claim denial, lease recovery and stale-worker fencing, bounded retries, and terminal DLQ delivery. A broker restart recovered an accepted upload. |
| 4. Media engines | Transparent PNG, EXIF-oriented JPEG, and short H.264 fixtures produced WebP variants without upscaling. Corrupt media and an oversized pixel header were rejected. |
| 5. Access and integration | Private download, cross-user denial, batch authorization, trusted service binding and shared access, revoked binding denial, concurrent bind/delete fencing, and avatar visibility. The NestJS reference adapter passed the mixed-reference rollout test. |
| 6. Maintenance | Missing callback reconciliation, exact-version deletion, abandoned-attempt sweep, late PUT after abort, atomic owner quota under concurrent traffic, Redis burst limiting, metrics, alert lint, and database restore. |
| 7. Local release rehearsal | Broker, database, and Redis outages, worker restart and backlog drain, API image rollback and re-upgrade, preserved file references, CloudFormation lint, and synthetic burst tests. Production acceptance is open. |
| 8. Domain boundaries | Import enforcement, independent policy and recovery unit tests, and the end-to-end suite against the same API, event, and SQL contracts. |

## Local burst run

Three seconds per target with one image worker, one video worker, and 10% short H.264 files. Time to ready is measured from the completion response. Timing and byte counts are from the individual fixture run.

| Target uploads/s | Completed | Init p95 | Complete p95 | Ready p95 | Time from start to drain | Original / variant bytes |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 6 | 18 | 12.3 ms | 11.7 ms | 573 ms | 3.64 s | 6,940 / 4,024 |
| 18 | 54 | 6.3 ms | 6.6 ms | 6.04 s | 9.38 s | 20,820 / 12,072 |
| 60 | 180 | 4.9 ms | 7.4 ms | 26.45 s | 31.47 s | 66,294 / 40,248 |

The 60/s burst exceeded the proposed thumbnail-readiness targets with one worker per media type. A second run used three image workers and two video workers in the same four-core local VM.

| Target uploads/s | Image ready p95 | Video ready p95 | Time from start to drain |
| ---: | ---: | ---: | ---: |
| 6 | 539 ms | 488 ms | 3.41 s |
| 18 | 1.56 s | 619 ms | 4.66 s |
| 60 | 11.27 s | 2.65 s | 14.94 s |

At 60/s the image p95 still exceeded the proposed 3-second target. These fixtures exercise the pipeline. Production capacity, cost, codec mix, and HA require representative validation.

## Reproduce

Run `make check nestjs-check`, then `make dev-key` and `docker compose up --build --wait --wait-timeout 120`. Use `make smoke integration` for functional validation. Run `make recovery` and `make load` on a disposable stack. For rollback, retain the previous image locally and run `BLOB_FLOW_ROLLBACK_IMAGE=<image> make rollout`.

Production gate depends on the real NestJS service and tenant contract, AWS and browser contract tests, representative business-traffic SLO and cost measurements, deployed monitoring and IAM, canary UAT, and security and operational sign-off. [Release runbook](runbooks/OPERATIONS.md)

OpenAPI, CloudFormation, Prometheus rules, and the GitHub Actions workflow passed local validation. The clean-stack run applied migration 6. The restore drill matched 66 files, 18 variants, and 73 outbox records.

