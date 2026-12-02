# 0001 Bootstrap the API and its database locally

The workspace contained the implementation plan. The NestJS source, its token format, existing infrastructure configuration, and production capacity figures were unavailable for discovery.

Phase 1 uses a dedicated local PostgreSQL database, a Goose migration job, and a restricted API login. Readiness checks the schema using that login. The first migration establishes file metadata identity and lifecycle fields. Upload sessions, jobs, bindings, and outbox migrations belong with their use cases.

JWT verification uses a configured RSA public key and requires RS256, issuer, audience, expiration, and subject. Confirm the real issuer, signing algorithms, key distribution and rotation, and owner and tenant claims before connecting NestJS. The separate metrics listener stays on loopback by default. Request logs and Prometheus metrics provide initial observability. Add trace propagation when work crosses service and worker boundaries.

Phase 0 still needs the current S3 and CloudFront policies, broker and Redis topology and headroom, application conventions, and product decisions about purposes, limits, and retention. Add each external dependency to the local stack when its first use case can exercise it.
