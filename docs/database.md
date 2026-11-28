# PostgreSQL schema and migrations

PostgreSQL holds the configuration catalog, delivery jobs, the event outcome index, and aggregation state. Kafka holds the retained event streams and the pipeline and delivery consumer offsets. The database schema is defined by the numbered SQL files. [Migrations](../internal/postgres/migrations)

## Where the database code lives

| Responsibility | Go code |
| --- | --- |
| Open the shared PostgreSQL connection pool | [internal/postgres/postgres.go](../internal/postgres/postgres.go) |
| Apply schema migrations and record applied versions | [internal/postgres/migrate.go](../internal/postgres/migrate.go) |
| Seed tenants, register schemas, publish pipeline versions, bind an incoming event | [internal/catalog](../internal/catalog) |
| Manage destination revisions, queue and lease jobs, query event history | [internal/delivery](../internal/delivery) |
| Own partition checkpoints, deduplicate samples, and update windows | [internal/aggregation](../internal/aggregation) |

## Tables

| Table | Identity and purpose |
| --- | --- |
| `meteor_migrations` | One row per applied migration version. The migration runner creates this ledger. |
| `meteor_tenants` | One row per tenant ID. |
| `meteor_event_schemas` | Immutable JSON Schema by tenant, event type, and schema version. |
| `meteor_pipelines` | One draft per tenant and pipeline ID. Each event type and schema version can have one pipeline per tenant. The row points to the active version and records whether admission is paused. |
| `meteor_pipeline_versions` | Published program by tenant, pipeline ID, and version. The API attaches this program and the registered schema to the Kafka input record. |
| `meteor_destinations` | Versioned settings for a tenant and route. Each revision has its own ID and configuration time. Signing credentials are referenced by name. |
| `meteor_delivery_jobs` | One row per tenant and deterministic delivery ID. Stores the destination revision, state, attempt count, lease, and scheduling times. The queued request body is cleared when the job reaches a terminal state. |
| `meteor_event_outcomes` | Sanitized processing outcome and source location, keyed by the outcome’s Kafka topic, partition, and offset. Event history is queried by tenant and event ID. |
| `meteor_aggregate_checkpoints` | Next Kafka offset and ownership epoch by consumer group, topic, and partition. `-1` marks a partition with no committed checkpoint. |
| `meteor_aggregate_keys` | Maximum observed event time, allowed lateness, and late event count by group, tenant, pipeline version, and aggregation key. |
| `meteor_aggregate_seen` | Deduplicates aggregation samples by group, tenant, and output ID. |
| `meteor_aggregate_windows` | Count, sum, minimum, and maximum for each aggregation key and time window. Reads derive the average and whether the window is final. |

The delivery consumer writes jobs and inspection rows in one PostgreSQL transaction before committing Kafka progress. If the same Kafka batch is read again, PostgreSQL’s unique keys prevent duplicate jobs and outcome rows. The aggregation worker checks the partition’s ownership epoch and writes window updates, deduplication records, and next offsets in one PostgreSQL transaction. It resumes from the database checkpoint after reassignment. [Delivery durability](decisions/0005-durable-delivery.md) · [Aggregation checkpoints](decisions/0006-aggregation-checkpoints.md)

## Migration order

| Version | Change |
| --- | --- |
| `001` | Tenants, event schemas, pipeline drafts, and published versions. [SQL](../internal/postgres/migrations/001_catalog.sql) |
| `002` | Destination revisions and durable delivery jobs. [SQL](../internal/postgres/migrations/002_delivery.sql) |
| `003` | Aggregation checkpoints, key state, deduplication, and windows. [SQL](../internal/postgres/migrations/003_aggregation.sql) |
| `004` | Processing outcome index and completed delivery index. [SQL](../internal/postgres/migrations/004_inspection.sql) |
| `005` | Trace context on delivery jobs. [SQL](../internal/postgres/migrations/005_delivery_trace.sql) |

The API embeds the SQL at build time and applies pending versions on startup. A PostgreSQL advisory lock serializes concurrent initializers. The SQL changes, ledger entries, and starter catalog for a new configured tenant commit together. An error rolls back that startup transaction. Compose waits for API readiness before starting delivery and aggregation. [API startup](../cmd/engine-api/main.go) · [Catalog initialization](../internal/catalog/catalog.go) · [Compose dependencies](../compose.yaml)

## Adding a migration

1. Add the next SQL file in `internal/postgres/migrations/`, such as `006_describe_change.sql`. Keep existing files and version numbers intact so existing databases retain their upgrade path.
2. Rebuild and start the API. Check the `meteor_migrations` ledger and verify the affected table and application behavior in an isolated database. Exercise both a fresh database and an upgrade from the previous version with representative rows already present.
3. Update this guide and the store and API documentation that the change affects. The runner applies forward migrations. For a recovery drill, restore into a new database and account for Kafka state separately. [Backup and restore runbook](runbooks/single-host.md)
