# Blob Flow operations

## Rollout and rollback

1. Verify the user and internal service token contracts, tenant boundaries, workload profile, retention, and approved media purposes. Confirm ownership, database headroom, RabbitMQ quorum topology and queue permissions, Redis headroom, and private origin configuration.
2. Build and scan the four immutable runtime images and the migration image. Record their digests and native codec versions. Apply additive migrations with the migration identity before deploying API and workers. Supply separate runtime credentials and route internal API calls privately.
3. Run sandbox tests against the real AWS buckets and CloudFront distribution. Check signed headers, checksum types, multipart, browser CORS, signed and public cache paths, service grants, and CDN invalidation. Keep production sessions and credentials out of local Compose.
4. Run the canary for a small chat-attachment cohort. Keep both reference types readable and verify outbox age, broker queues, worker failures, latency, business traffic, and deletion.
5. On rollback, stop new canary writes and restart the previous compatible image using its recorded digest. Keep the additive schema and both reference readers. Let queued jobs drain. Reconcile the pending business bindings before expanding the cohort.

The local rehearsal uses `BLOB_FLOW_ROLLBACK_IMAGE=<retained-local-image> make rollout`. The Compose image override switches the API while preserving the database. `make nestjs-check` exercises canary routing and both reference types. [Compose override](../../deployments/compose/api-image.yaml)

## Faults and backlog

- During a broker outage, check `blob_flow_oldest_due_seconds{queue="outbox"}`, broker reachability, quorum, and publisher returns. Keep the database available. The dispatcher retries unconfirmed events, and an old backlog can pause new sessions.
- For expired worker leases, check the `lease` and `media` series, queue ready and unacked counts, decoder exit status, scratch space, and native memory. The worker has one in-flight job per process and stops work before its lease expires. Maintenance reschedules expired leases.
- Examine the image or video DLQ along with the job status and `last_error`. After correcting the cause of a failed job, run the maintenance image with `replay <job-id> <operator-id>`. Check `job_replays` for the audit record. Invalid media requires a new upload.
- A Redis outage pauses init and part signing. Status, abort, and completion stay usable. Verify Redis reachability and deadline errors before restoring grant traffic.
- For versioned storage errors, check the caller's bucket permissions, key and pinned version, versioning state, and KMS permissions. A blank or null source version cannot enter the processing queue.
- Monitor `upload` and `deletion` age. The maintenance process applies bounded checks, removes recorded versions, and sweeps abandoned derivative attempts. Configure the original bucket's abort-incomplete-multipart lifecycle rule.
- For urgent takedowns, disable new access first, invalidate the affected public or private CDN prefix, and verify cache expiry. Respect active bindings and retention holds before physical deletion.

Import the local Grafana dashboard with the Prometheus datasource. Point Prometheus at the API metrics listener and import the alert rules. Scrape current broker ready, unacked, and DLQ metrics separately. [Dashboard](../../deployments/monitoring/dashboard.json) · [Prometheus rules](../../deployments/monitoring/alerts.yaml)

## Backup and costs

Use PostgreSQL PITR and version-aware bucket retention per the approved RPO and RTO. Restore to a separate environment, compare metadata, variant and event counts, then verify a sample of exact source and derivative versions before redirecting traffic. The local drill used `pg_dump -Fc` and `pg_restore --exit-on-error` against a separate database.

The burst rehearsal reports source and derivative storage bytes and elapsed work. Price those against the measured workload and actual region. Include S3 requests and versions, CloudFront egress, worker CPU and scratch, broker durable storage, database, Redis, metrics, and backup. Separate synthetic burst measurements from production capacity and budget estimates.

