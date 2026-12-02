# Database backends

Set the same database configuration on the API, image worker, video worker, and maintenance worker. Each deployment selects one database for file metadata, upload sessions, bindings, jobs, and the outbox. Redis and RabbitMQ retain their existing roles.

| Variable | PostgreSQL | MongoDB |
| --- | --- | --- |
| `DATABASE_DRIVER` | `postgres` (default) | `mongodb` |
| `DATABASE_URL` | `postgres://user:password@host/db` | `mongodb://user:password@host/?replicaSet=rs0` or an Atlas SRV URI |
| `MONGODB_DATABASE` | Omit | Database name |

## Schema setup

- For PostgreSQL, run the existing Goose migrations using the migration role.
- For MongoDB, run the maintenance image with the `migrate-db` argument using the migration identity before starting the other processes. This idempotently prepares the collections and indexes. MongoDB must support multi-document transactions. Use an authenticated replica set or Atlas cluster for production. [MongoDB transaction requirements](https://www.mongodb.com/docs/manual/core/transactions-production-consideration/)

The local MongoDB Compose overlay runs an unauthenticated single-node replica set for development. It publishes MongoDB on loopback for integration tests. Production deployments should supply authenticated connection settings through their secret manager.

MongoDB commits processing state, source evidence, the media job, and its outbox entry in one transaction. Job leases, outbox claims, and binding changes also use atomic updates or transactions. The upload quota serializes concurrent reservations under the same owner. API paths, event payloads, S3 object layouts, and metrics remain compatible.

Choose isolated RabbitMQ vhosts and Redis instances for independent deployments. Keep a deployment on one database unless you have prepared and validated a separate data migration. Selecting the other driver creates a new metadata store and does not copy existing records.

## Local checks

Use `make smoke integration` with PostgreSQL and `make smoke integration-mongo` with the MongoDB overlay. The MongoDB suite covers transactional completion rollback, job lease recovery, and versioned deletion in addition to the shared HTTP tests.

To run the outage rehearsal against the example MongoDB stack, run the following from the repository root.

```sh
COMPOSE_PROJECT_NAME=blob-flow-mongo \
COMPOSE_FILE="$PWD/compose.yaml:$PWD/compose.mongo.yaml" \
BLOB_FLOW_INTEGRATION_DB=mongodb make recovery
```
