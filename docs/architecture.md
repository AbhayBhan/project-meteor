# Project Meteor architecture

```text
Producer -> Go API -> incoming-events -> Pipeline worker -> processed-events -> Delivery worker -> HTTPS/Lambda
               |                                   |            |                  |
        PostgreSQL catalog                         |            +-> PostgreSQL outcome index and delivery queue
                                                   +-> failed-events -> outcome index
                                                   +-> aggregation-events -> Aggregation worker -> PostgreSQL windows/checkpoints
Dashboard -> Go health/SSE and admin APIs
```

The project began with a written implementation contract before it had application code or Git history. The first local run used native services. Docker Compose is now the default development runtime. [V1 implementation plan](implementation-plan.md) · [Compose runtime decision](decisions/0003-compose-development-runtime.md)

## Phase 1 boundaries

- **Ingestion.** One Go process validates the fixed envelope and an embedded, versioned JSON Schema for `message.received` v1. A local bearer token binds the request to one configured tenant. A known tenant field, if present in the body, must match that identity. The event ID is a client-supplied UUID; reuse it on retries. The API records server-side `ingested_at` and writes to one pre-created topic using `(tenant_id, event_id)` as the record key. The single request path waits for `acks=all` before returning `202`.
- **Worker.** A separate Go process consumes bounded batches from an independent inspection group. It emits structured observation logs. It starts from the earliest retained offset because there is no durable processing output to justify source commits in this phase. The worker is restartable independently of HTTP admission.
- **Health.** Go HTTP routes expose liveness, ingestion readiness, and the dashboard's component checks. Kafka readiness checks the configured topic's partition leaders. The worker reports group assignment. PostgreSQL is checked with a real connection and ping. The same-origin React dashboard uses Fetch with a short poll interval and an explicit unavailable state when the API cannot be reached.
- **Persistence.** Kafka contains the input log and group coordination data. PostgreSQL has no per-event writes. The future control plane will own schema versions, pipelines, destinations, and operational metadata. Future aggregation and delivery consume independently from `processed-events`.

## Phase 2 boundaries

PostgreSQL now stores tenant schemas, pipeline drafts, and immutable published versions. Ingestion validates against the current schema and captures the published snapshot in Kafka. A separate processing group runs the snapshot and atomically publishes its outcome and input offset using Kafka transactions. The dashboard shows the real pipeline worker readiness. The Phase 1 inspection role remains available for native debugging. See the [versioning and transaction decision](decisions/0004-versioned-pipelines.md).

## Delivery, aggregation, and operations

- **Delivery.** A separate consumer group writes a tenant-scoped PostgreSQL job before committing source progress. A leased dispatcher runs bounded HTTPS or Lambda attempts and records a stable per-route outcome. [Delivery decision](decisions/0005-durable-delivery.md)
- **Aggregation.** Kafka transactions fan out compatible results by immutable aggregation key. PostgreSQL applies fenced partition checkpoints, deduplication, and event-time windows together. [Aggregation decision](decisions/0006-aggregation-checkpoints.md)
- **Engine bay.** Overview streams cached, measured health, offset lag, and recent activity. Configuration exposes destinations and aggregation settings. Results shows tenant-scoped outcomes and eligible processing replays. A separate viewer credential grants read-only local access. [Index and replay decision](decisions/0007-engine-bay-data-and-replay.md)
- **Public demo.** When enabled, Overview starts a bounded synthetic burst for a separate tenant and shows confirmed Kafka acknowledgments, indexed outcomes, and committed aggregation samples. [Demo admission and receipts](decisions/0011-public-demo-events.md)
- **Operations.** An optional Compose overlay adds Prometheus and a local OTLP collector. The local operator path includes a PostgreSQL backup/restore drill and bounded benchmarks. The Azure development stack runs commit-tagged images built by GitHub Actions. [Single-host runbook](runbooks/single-host.md) · [Azure deployment](deployment.md) · [Measured results](performance.md)

The API contract defines the current endpoints and error codes. Local limits include one JSON event per request, a 64 KiB body, an event timestamp from seven days in the past through five minutes in the future, and a bounded Kafka acknowledgment wait. The input, processed, and failure topics start with one partition each, and the aggregation topic starts with three. Kafka uses one replica, 24-hour retention, 256 MiB of configured retention per partition, and 64 MiB log segments. Retention settings are cleanup thresholds and can temporarily be exceeded. [API contract](../api/openapi.yaml) · [PostgreSQL schema guide](database.md)

## Milestone checklist

| Phase | Acceptance gate |
| --- | --- |
| 0. Audit and plan | Document the architecture, API, decisions, native setup, risks, and test gates. |
| 1. Runnable backbone | Boot Kafka and PostgreSQL, verify real component health, accept an authenticated event after a Kafka ack, inspect the record directly, and replay it after a worker restart. Verify that validation rejects bad input and a Kafka failure cannot yield HTTP 202. |
| 2. Configurable execution | Publish immutable schema and pipeline versions, bind at admission, exercise durable output and replay-safe offsets. |
| 3. Delivery | Verify retryable, ambiguous, and terminal outcomes using local HTTP and Lambda test doubles. |
| 4. Aggregation | Persist window state and partition offsets atomically. Test restart, fencing, late records, and duplicate handling. |
| 5. Engine bay | Verify real live rates, version publication, and event inspection with admin authorization. |
| 6. Operations | Verify private ports, telemetry, restore procedures, and single-host deployment after authorization. |
| 7. Benchmark | Report measured saturation, latency, resource consumption, and recovery on documented hardware. |

Open decisions include production tenant provisioning and quotas, schema compatibility rules, deduplication of repeated ingress requests at sustained load, retention and recovery sizing, and latency SLO boundaries. Host and broker limits require workload-specific measurement. [V1 acceptance gates](implementation-plan.md#14-implementation-milestones-and-acceptance-gates)
