# BUILD_HANDOFF.md

# Architecture V1 — Configurable High-Volume Event-Processing Platform

**Prepared:** 2026-11-28  
**Audience:** Codex or another AI coding agent working in this repository  
**Status:** Implementation handoff for a proposed V1 architecture. Not a performance certification or final production security review.  
**Related materials:** `HANDOFF.md` (project history and original requirements); `single_ec2_event_processing_architecture.png` (conceptual visual, NOT an authoritative wiring diagram).

> **Codex: read this entire document before editing code.** Use it as the primary implementation brief. The original `HANDOFF.md` explains the design conversation and user preferences. Where the conceptual diagram conflicts with precise flows below, **this written document takes precedence**. Build iteratively; never represent unimplemented features as completed.

---

## 1. Mission and non-negotiables

Build a configurable, self-hostable event-ingestion and processing platform with an unusually transparent **engine-bay administration UI**. Operators should be able to inspect how events enter, traverse Kafka, execute configured pipelines, branch into aggregation and delivery, retry, fail, recover, and appear in operational telemetry.

The first deployment is **one AWS EC2 instance** with Docker Compose. All core platform services run on that host. This simplifies the first build but is **one failure domain and NOT high availability**. Structure modules so that splitting onto multiple instances later is possible.

User goals:

- A product rather than a toy throughput demo: reliable event receipt, configurable pipelines, durable routing, retry/recovery, observability, configurable destinations, and live administration.
- Users configure event/pipeline boundaries; do not hard-code one business event schema or workflow.
- Fixed security/identity envelope (including a UUID event ID) and flexible, validated business payloads.
- Deliver results to external HTTPS endpoints and AWS Lambda; later add connector adapters and AI-assisted administration.
- Go core, React + TypeScript dashboard, Kafka stream, PostgreSQL metadata/checkpoints, Prometheus/OpenTelemetry observability.
- The developer is experienced in TypeScript/backend systems but relatively new to Go. **Use clear, reviewable code and explain concurrency, failure paths, trade-offs, and tests.** Do not require a separate Go course.

### Initial target workload (NOT a measured capability)

| Requirement | Initial target |
|---|---:|
| Registered clients/tenants | 10,000 |
| Average ingress | 50,000 events/sec |
| Peak ingress | 200,000 events/sec |
| Average event payload | 1 KB |
| Processing latency | Under 5 seconds (percentile and boundary TBD) |
| Aggregation windows | 1 minute, 5 minutes, 1 hour |
| Availability aspiration | 99.9% (cannot be honestly promised on one EC2 instance) |

At 1 KB average event size, 50K/sec is ~50 MB/sec and ~4.32 TB/day before replication, indexes, headers, etc.; 200K/sec is ~200 MB/sec of ingress payload alone. **Do not claim these rates are supported before benchmarking and sizing.** Never silently choose EC2 resources based only on these numbers.

---

## 2. What is decided versus what remains provisional

### User-confirmed direction

1. One EC2 instance for V1, exposing an admin web UI from that instance.
2. Configurability of schemas, event boundaries, processing pipelines, and output destinations is essential.
3. A standard event envelope with UUID/event ID and security information; extensible payload.
4. The product routes processed output to external services, including HTTP endpoints and Lambda.
5. Single coherent engine-bay view showing internal components working, plus administration/configuration.
6. Continue with Go + Kafka direction, with AI-assisted implementation and comprehensible design.
7. Incoming events must not dynamically create Kafka topics; topic/pipeline provisioning is controlled by administrators.
8. API success on ingestion occurs only after the required durable Kafka acknowledgement.

### V1 engineering selections made during the architecture conversation

- Modular Go codebase; independently runnable logical roles when useful, not an uncontrolled microservice sprawl.
- Docker Compose on EC2; HTTPS reverse proxy; React/TypeScript admin UI.
- Single-node Kafka KRaft for **the first deployment only**.
- PostgreSQL for control-plane configuration, status metadata, and aggregation checkpoints.
- At-least-once processing/delivery, with explicit idempotency boundaries and duplicate handling.
- Separate aggregation consumer role, **partitioned by aggregation key**, rather than a single global aggregator.
- Delivery workers separate from aggregation, each consuming processed outputs through independently tracked durable progress.
- Checkpointed aggregation state and source offsets in the **same database transaction**, with a starting checkpoint cadence of ~10 seconds (configurable and subject to tests).
- Operator-facing live health/throughput/lag/failure status, using Prometheus/OpenTelemetry and structured application telemetry.
- EBS volumes for on-host persistence and off-host S3 backup/recovery mechanisms.
- AI is deferred, advisory, permission-bound, and **not** in the critical ingestion/delivery path.

### Choices to verify in implementation, not pretend were settled

- Exact EC2 class, CPU/RAM/disk throughput, Kafka partition count, retention, compression, and batching.
- Precise latency SLO definition (p95 vs p99, client submit vs delivery vs aggregate visibility).
- Event-status retention and cost at high load, dashboard freshness, audit retention.
- Strong requirements for exactly-once aggregation output versus replay-safe eventual correctness.
- Supported pipeline DSL and transformation set, late-event policy, maximum event sizes.
- Multi-tenant isolation policy, quotas, authentication mechanism, secret handling, RBAC matrix.
- Disaster recovery RPO/RTO and backup schedules; workload-specific definitions of availability.
- Cloud cost budget, load-generation hardware, and benchmark methodology.

**Codex should implement safe, documented defaults for these where needed, expose configuration, and log them in `docs/decisions/`; do not fabricate a final agreed product contract.**

---

## 3. Architecture: the authoritative logical flow

```text
EXTERNAL                          ONE EC2 / ONE FAILURE DOMAIN
--------  +-------------------------------------------------------------------+
Producers -> HTTPS reverse proxy -> Go Ingestion API                            |
          |                           | validates/authenticates/routes          |
Admin --->|-> React/TS Admin UI       | Kafka producer waits for required ack   |
          |                           v                                          |
          |                    Kafka: incoming-events                            |
          |                           | consumer group: pipeline-processing       |
          |                           v                                          |
          |                    Go Pipeline Workers                               |
          |                           | transform/filter/route per config version|
          |                           v                                          |
          |                    Kafka: processed-events                           |
          |                      /                    \                           |
          |       consumer group: aggregation      consumer group: delivery      |
          |                     v                         v                     |
          |             Go Aggregator(s)           Go Delivery Workers ----------+--> HTTPS endpoints
          |                     |                    |                            +--> AWS Lambda
          |                PostgreSQL                | retry/backoff/terminal     |
          |               checkpoint +              | outcomes                  |
          |               aggregate tables          v                            |
          |                                durable statuses/metadata             |
          |                                                                   |
          |      Configuration + Status API --> Admin UI live engine-bay view    |
          |      Metrics/Logs/Traces --> Prometheus/OTel pipeline --> Admin UI   |
          |                                                                   |
          | Kafka data + PostgreSQL data --> Encrypted EBS volumes               |
          +-------------------------------------------------------------------+
                                      |
                              Off-instance backups -> S3
```

### Important correction to the illustrative graphic

**The dedicated aggregator is NOT upstream of delivery.** Both aggregation and delivery independently consume `processed-events` (or derived durable branch topics once justified). This ensures a broken analytics worker does not prevent delivery, and a destination outage does not stop aggregation. Do **not** implement the diagram's ambiguous linear `pipeline -> aggregator -> delivery` arrows.

Similarly, a Kafka acknowledgment means **accepted into the Kafka log under the configured durability policy**, not delivered to an external destination.

### Logical service roles

| Role | Responsibilities | Notes |
|---|---|---|
| Reverse proxy | HTTPS/TLS, route UI + APIs, limits, headers | Caddy or Nginx; choose one and document |
| Ingestion API (Go) | Auth, envelope validation, schema lookup, quota/size checks, Kafka publish/ack | Fast, bounded, no processing in request path |
| Pipeline workers (Go) | Consume, apply validated/versioned processing config, emit durable results | Bounded concurrency; source offset commit only after durable output |
| Aggregation workers (Go) | Partition-keyed 1m/5m/1h windows, checkpoint state/offset, serve aggregate reads | No single centralized throughput bottleneck |
| Delivery workers (Go) | Deliver via HTTP/Lambda adapters, retries, idempotency headers, dead-letter outcome | Avoid infinite retry blocking a partition |
| Control/status API (Go) | Admin auth, pipeline CRUD/version publishing, diagnostic reads, event status | Scope all data by tenant and role |
| Frontend (React/TS) | Config forms, pipeline topology, live stats/diagnostics, event trace | Never read Kafka/Postgres directly from browser |
| Kafka | Durable input/output event logs and replay | Single-node KRaft initially; not HA |
| PostgreSQL | Configuration, versioning, aggregation checkpoints, terminal delivery records, indexed status | Avoid per-event transition write amplification |
| Observability | Metrics, traces, structured logs, dashboards and alerts | Aggregated telemetry, not one UI message per event |

Separate **logical modules** now. Separate deployable binaries/containers only when isolation, scaling, or operability requires it. A Go monorepo with `cmd/` entry points is appropriate.

---

## 4. Event envelope and ingestion contract

### Proposed JSON event envelope (draft to implement and version)

```json
{
  "event_id": "019abce4-1a75-7ed2-a468-83dd6f2d537e",
  "tenant_id": "tenant_example",
  "event_type": "payment.completed",
  "schema_version": 1,
  "event_time": "2026-11-28T06:00:00Z",
  "correlation_id": "corr_example",
  "payload": {
    "amount": 500,
    "currency": "INR"
  }
}
```

- Use UUIDv7 if a stable, interoperable library is available; validate UUIDs on receive. A client may supply a valid event ID for retries, or the system may issue one under a documented API contract. Do not generate a different identity for each retry of the same logical event.
- **Authenticated tenant identity overrides/validates client-provided `tenant_id`**. Prevent cross-tenant spoofing.
- `event_type` + `schema_version` select an **admin-published** payload schema / pipeline version. The payload is configurable and validated against the configured schema.
- `event_time` is producer-supplied event timestamp (bounded by configured skew policies); also record an authoritative `ingested_at` timestamp server-side.
- `correlation_id`/trace metadata enable tracing. Do not expose secrets or sensitive payload contents in metrics/logs.
- Signature verification, if enabled, is based on authenticated transport headers (e.g., HMAC of canonical/raw request bytes) and stored per-tenant secrets, **not** on blindly trusting a `signature` field inside the event payload.
- Enforce maximum body/event size, schema validation, reasonable timeouts, rate limits, and input rejection with stable error codes.
- Define whether arrays/batch submissions are supported; **start with single-event ingestion and document batch API as a future optimization**.

### Suggested public endpoints (versioned, provisional)

```text
POST /api/v1/events                 ingest one event
GET  /api/v1/events/{event_id}     get visible lifecycle/last known outcome
GET  /api/v1/health/live           lightweight process liveness
GET  /api/v1/health/ready          dependency readiness
```

Use appropriate semantics:

- Return `202 Accepted` (including `event_id` and accepted timestamp) **only after** configured Kafka producer acknowledgment is received.
- Return clear `400/401/403/404/422/429/503`-class responses as appropriate; keep exact mappings in an OpenAPI specification and tests.
- On timeout or broken client connection, Kafka may have accepted the record even if the client saw no response. Require stable event IDs/idempotency keys and make retries safe. **Never promise no duplicates merely because the producer is idempotent.**
- A single-node Kafka broker cannot survive node loss while preserving service availability; explicit health/readiness signals and error responses are essential.

### Deduplication policy

Implement at-least-once semantics with a **tenant-scoped `(tenant_id, event_id)` identity** and explicit replay/side-effect handling. Select and document a scalable deduplication strategy before calling the ingestion path production-ready. A naïve PostgreSQL `INSERT` on **every** incoming event at peak throughput conflicts with the goal of minimizing write amplification. For initial functional V1 tests, a DB-backed dedupe index may be acceptable at lower scale, but benchmark it and do not silently present it as a 200K/sec-ready choice.

---

## 5. Admin-managed schemas, pipelines, routing, and tenant boundaries

Model these as separate concepts:

- **Tenant / client**: ownership, credentials, quotas, isolation.
- **Event type and schema version**: recognized input shape and validation.
- **Pipeline**: a named set of operations, filters, destinations, and optional aggregation rules.
- **Published pipeline version**: immutable execution config used for a given input event (store version or an immutable reference with the event).
- **Kafka topic**: internal transport; **not** one topic per tenant or one topic per incoming event.
- **Destination**: named output connector configuration referencing encrypted/managed credentials.
- **Aggregation definition**: aggregation key(s), measures, window type, lateness policy, and output/visibility.

Admin-only operations: create, validate, publish, pause/resume, and version pipeline definitions; register schemas; register destinations; view status and resource usage. User-controlled payloads must not create Kafka topics or workers on ingestion.

Start with a **safe, deterministic pipeline operation registry**, e.g. validate, select/map fields, filter, add metadata, route, and transform using a constrained declarative expression language. Do not run untrusted arbitrary Go, JavaScript, shell, or customer-uploaded code inside the engine process. If arbitrary code is introduced in a future release, require sandboxing and resource limits.

Config updates must be safe: **publish immutable versions** and decide version binding at ingestion. Workers must resolve that same published version when replaying. Preserve old versions as long as retained in-flight events reference them. Reject malformed/incompatible configs before publishing.

Use a small, explicit RBAC matrix (e.g. `platform_admin`, `tenant_admin`, `operator`, `viewer`), least privilege, tenant-scoped queries, and audited admin changes. Do not embed connector secrets in Kafka events or UI responses.

---

## 6. Kafka contracts and offset discipline

Proposed logical topics (names configurable/prefixed for deployment environment):

```text
incoming-events
processed-events
failed-events or dead-letter-events (when DLQ behavior is implemented)
```

- `incoming-events` stores accepted event envelopes and immutable execution references.
- `processed-events` stores stable output records including original `event_id`, `tenant_id`, source/pipeline version, routing metadata, output ID, and results needed by aggregation and delivery. **One source event may produce multiple output records; identify each deterministically.**
- A DLQ records terminal processing/delivery failures **with sanitized error metadata and replay controls**; do not blindly auto-replay poison messages.
- Distinct consumer groups: processing, aggregation, delivery. No assumption that a single group shares records with the other groups.
- Partition key must support the required ordering/aggregation semantics; do not default blindly to tenant ID (a hot tenant can create a hot partition). Specify keys, skew behavior, and rebalance procedures.
- Use a producer acknowledgment policy compatible with the selected broker topology. `acks=all` alone is not HA or zero-data-loss proof, especially with replication factor 1.
- Never commit a processing source offset before downstream result publication is durable. Use Kafka transactions for consume-transform-produce with offset inclusion **if the selected Go client and configuration support it correctly**; otherwise build a tested idempotent outbox/recovery design. Do not claim exactly-once processing across PostgreSQL/HTTP/Lambda.
- Batch Kafka operations, use bounded buffers and in-flight limits, implement backpressure and graceful shutdown, and expose consumer lag / oldest message age / rebalance telemetry.
- When data expires from Kafka, source replay cannot restore it. Set retention with explicit recovery horizons, backup assumptions, and disk budgets. **At 4.32 TB/day average raw payload, local retention sizing is a major design constraint.**

---

## 7. Aggregation architecture and crash consistency

**Decision:** dedicated logical aggregation workers, each owning assigned Kafka partitions/aggregation keys. No single central aggregator process that serializes all traffic.

Starting aggregate operators: `count`, `sum`, `min`, `max`, `average`. Start with **tumbling** windows of 1 minute, 5 minutes, and 1 hour. Consider sliding windows later. Prefer event-time semantics with configurable lateness and clear handling of out-of-order/too-late events; implementation must state how completeness/watermarks work.

Example aggregation identity:

```text
(tenant_id, pipeline_id, pipeline_version, aggregation_definition_id, key, window_start, window_end)
```

Memory holds active windows; PostgreSQL stores aggregate state/checkpoints and resulting materialized windows. Track aggregate state **and the consumed Kafka offsets** together, in a **single database transaction**, so after crash/restart a worker can restore state and resume *after* the checkpointed offset without double-applying the earlier records.

### Critical invariants

1. A checkpoint transaction includes both the aggregate state updates and the corresponding **per-topic/per-partition** processed offsets. One global offset is invalid for a multi-partition consumer.
2. A worker recovering from PostgreSQL must seek to the DB checkpoint position, not assume Kafka's committed group offset is the same.
3. Partition reassignment needs **fencing/ownership epochs** so a stale worker cannot overwrite a replacement's checkpoint. Explicitly test rebalances and concurrent checkpoint attempts.
4. If the process dies **before** the DB transaction commits, the transaction must roll back and records may replay. The replay must reconstruct exactly the intended persisted state.
5. If the DB transaction commits but Kafka offsets do not, database checkpoint remains the source of truth for this aggregation recovery path; Kafka's group offset can be reconciled.
6. Persist incremental state (and sufficient window metadata) efficiently; do not rewrite an unbounded map on every checkpoint.
7. Aggregate outputs published to an external system need a separately designed idempotent publication mechanism. Atomic DB state/offset checkpointing alone does **not** make external publications exactly-once.

Start with a configurable **10-second checkpoint target** (original idea 10–20 seconds). Benchmark checkpoint load. Temporary dashboard previews may update faster but should be identified as provisional until finalized/persisted.

### Recovery tests that must pass

- Kill worker before a checkpoint: replay reconstructs correct values.
- Kill worker immediately after DB commit but before Kafka commit: no double count.
- Restart full stack: checkpoint restoration and retention checks.
- Force a partition rebalance with two workers: ownership fencing prevents corruption.
- Inject out-of-order and duplicate events: published behavior matches documented policy.
- Fill disk / suspend PostgreSQL: backpressure and failure visibility, not silent loss.

---

## 8. Processing completion, delivery, retries, and statuses

**Do not conflate processing success with destination delivery.** User-facing semantics can call a pipeline routed/processed when its required output has been durably enqueued; the system must separately expose **destination acknowledgment** and, when supported, downstream execution completion.

Suggested lifecycle (not necessarily persisted as a row for every transition):

```text
ACCEPTED -> PROCESSING -> PROCESSED -> DELIVERY_PENDING
                                           |-> DELIVERED
                                           |-> RETRYING -> DELIVERED
                                           |-> terminal FAILED / DEAD_LETTERED
```

A rejected event is never accepted by Kafka and is reported at the API boundary. Processing failures before output publication take their own retry/DLQ path. Multi-destination deliveries require **per-destination** state rather than a single ambiguous `DELIVERED` flag.

### Delivery adapters

- HTTP: configured URL/method, signed request where enabled, timeouts, safe headers, event and delivery IDs, exponential backoff with jitter, bounded attempts, retryable/permanent error classification, SSRF protections (block unsafe internal targets unless explicitly authorized), secret redaction.
- Lambda: explicit invocation mode (`RequestResponse` vs `Event`), IAM credentials via instance role, configurable timeout/retries. For async invocation, API acceptance is **not** proof the Lambda function succeeded.
- Future: plugin/adapter interface for other services without affecting core pipeline logic.

Durability: the output record must be in a durable Kafka topic before source offset advancement; delivery progress must be restart-safe. Track delivery IDs deterministically, and use destination idempotency keys or contracts wherever possible. **An HTTP timeout can mean the destination succeeded but the acknowledgement was lost**; retries may duplicate side effects. Do not promise globally exactly-once delivery.

Status design must scale. At 200K/sec, updating a PostgreSQL row on every event state change is not acceptable by default. Implement a bounded/retained status index for key milestones, stream aggregated health for dashboard, and document whether individual-event status queries are exhaustive, sampled, or retained for a limited window. Do not fake comprehensive per-event visibility.

---

## 9. PostgreSQL: responsibility and initial model

Proposed tables/concepts (draft names; migrations are authoritative):

```text
tenants
users / roles / user_tenant_memberships
api_credentials (hashed IDs/keys; never plaintext)
event_schemas (tenant, event_type, schema_version, schema body)
pipelines (tenant, name, active_version, status)
pipeline_versions (immutable validated configuration, published_at)
destinations (tenant, type, settings, secret reference)
aggregation_definitions
aggregation_state (aggregate identity + state blob/counters + owner epoch)
aggregation_checkpoints (consumer group, topic, partition, offset, owner epoch, timestamp)
aggregate_results (window keys, values, finality, updated_at)
delivery_status / terminal_delivery_outcomes (scoped and retention-bounded)
event_status_index (retention-bounded if enabled)
admin_audit_log
```

- Add migrations, indexes, unique constraints, retention/cleanup jobs, transaction boundaries, and tenant-safe queries.
- Consider partitioned tables and batch writes for heavy result/status workloads only after access patterns/volume testing.
- Never store cloud access keys or destination signing keys in plaintext. Use AWS Secrets Manager/SSM with role-based access when deployed on AWS; a documented secure local-development alternative is acceptable.
- Keep configuration/state storage distinct from high-volume telemetry. Prometheus metrics should not be computed by repeated full-table scans.

---

## 10. Live engine-bay UI: required product experience

**React + TypeScript** app served over HTTPS from the EC2 reverse proxy. Choose a standard state/query library and document the choice. A clear and useful initial UI must provide:

1. **Topology view:** live graph of producer ingress -> Kafka topics -> processing consumer groups -> aggregation and destination delivery branches, with status, rate, and lag on nodes/edges. Show the single-host boundary explicitly.
2. **Overview:** ingress/sec, processed/sec, successful deliveries/sec, error/retry rates, consumer lag and age, p50/p95/p99 timings (only when measurable), CPU/memory/disk, Kafka and PostgreSQL health.
3. **Pipeline admin:** list, create draft, validate, version, publish, pause/resume pipelines. Show schemas, operations, routing, aggregation, and destinations.
4. **Event inspection:** search by tenant/event ID, timeline of known milestones, per-destination outcomes, error reasons where retained; clearly disclose limits of status retention.
5. **Operational controls:** view active worker groups and partition assignments; inspect DLQ; controlled replay/retry with authorization and audit.
6. **Diagnostics:** logs/traces links, checkpoint timestamps, recovery actions, backup freshness, failure state and actionable alerts.

Use SSE initially to stream **rate-limited aggregated** operational updates to the UI. The browser must not subscribe to each of 200K events/sec. Avoid a beautiful visualization disconnected from actual measured backend counters. Expose consistent API contracts and seed synthetic demo telemetry only in explicitly labeled demo mode.

Security: admin authentication, RBAC, CSRF protection for cookie-auth flows, secret redaction, TLS, strict CORS, rate limits, safe proxy headers, audit admin actions; no unauthenticated admin route exposed to public Internet.

---

## 11. Observability and operations

- Use structured JSON logs with service, instance, partition, tenant (when appropriate), pipeline version, correlation ID, event/output ID, error classification and durations. Mask payload PII and secrets.
- OpenTelemetry instrumentation for ingestion -> Kafka producer -> consumers -> processing -> delivery spans, as feasible with cross-Kafka trace context.
- Prometheus metrics for ingress, accepts/rejections, producer ack latency, processing time, queue age/lag, worker utilization, delivery outcomes, retries, DLQ, checkpoint age/duration, rebalance count, Kafka/Pg/disk pressure.
- **Control metric cardinality**: do not add raw event IDs or unbounded tenant IDs as Prometheus metric labels.
- Expose internal health endpoints and actionable alerts for lag, disk filling, checkpoint staleness, Kafka unavailability, PostgreSQL issues, repeated destination failure, failed backups.
- Separate metrics/trace/log plumbing from domain event storage. Document how logs and traces are retained on a finite EC2 disk.
- Document graceful shutdown, draining in-flight work, avoiding early commits, startup dependencies, and recovery procedures.

---

## 12. Deployment and security

### Containerization

Local and initial EC2 deployment via Docker Compose. A reasonable starting set:

```text
reverse-proxy
admin-web
engine-api
engine-worker         # one process may host pipeline, aggregate and delivery roles initially;
                      # role-specific commands/config must remain separated
kafka                 # single-node KRaft, one failure domain
postgres
prometheus
otel-collector        # optional to start; include when traces are wired
```

Add services as justified; avoid premature multi-service complexity. Container restart policies do not protect from host failure. Keep Kafka/Postgres data on persistent encrypted EBS mounts and avoid accidentally deleting data with `docker compose down -v`.

### EC2 deployment guidelines

- Use dedicated instance role rather than static AWS secrets; scope IAM permissions for Lambda invokes, S3 backup, Secrets Manager/SSM, and monitoring.
- TLS terminating at reverse proxy; security groups permit only necessary inbound ports (normally 443 and tightly restricted SSH/admin access). Kafka, PostgreSQL, Prometheus and internal APIs must not be publicly accessible.
- EBS encryption, persistent mounts, appropriate filesystem and disk monitoring, backup automation, documented restore steps.
- PostgreSQL consistent backups plus WAL/PITR if desired; S3 stores *off-host* artifacts. An EBS snapshot alone or copying live Kafka files is not automatically a valid application-consistent disaster recovery plan.
- Kafka single-node KRaft, replication factor 1; do not label this highly available. Backups and retention do not provide automatic service failover.
- Rebuild and restore from a fresh EC2 instance must be tested; persist Compose configs, secrets references, migration state and runbooks.
- No real AWS mutations or deployment unless the user provides access and authorizes the specific environment and actions. Never print or commit AWS credentials.

### Security boundaries

Default-deny network exposure; tenant isolation; credentials hashed or secret-managed; signature validation optional but correctly modeled; outbound destination allowlist/SSRF controls; least-privilege AWS roles; signed delivery where applicable; admin audit logs; resource quotas; abuse/rate limiting; dependency scanning and reproducible builds.

---

## 13. Recommended repository structure

Adapt to existing code; do not overwrite established project files without reviewing them.

```text
.
├── BUILD_HANDOFF.md
├── HANDOFF.md
├── README.md
├── Makefile
├── .env.example                    # NEVER real secrets
├── api/
│   └── openapi.yaml
├── cmd/
│   ├── engine-api/
│   ├── engine-worker/
│   └── admin-api/                   # optional split: can share engine-api initially
├── internal/
│   ├── config/
│   ├── domain/                      # event envelope, immutable records, IDs
│   ├── ingress/
│   ├── auth/
│   ├── schema/
│   ├── pipeline/
│   ├── kafka/
│   ├── aggregation/
│   ├── delivery/
│   │   ├── http/
│   │   └── lambda/
│   ├── status/
│   ├── admin/
│   ├── storage/
│   └── telemetry/
├── migrations/
├── web/                             # React + TypeScript engine-bay UI
├── deploy/
│   ├── compose.yaml
│   ├── reverse-proxy/
│   ├── prometheus/
│   ├── otel/
│   └── aws/                         # optional IaC, after approval
├── loadtest/
├── tests/
│   ├── integration/
│   ├── failure/
│   └── e2e/
└── docs/
    ├── architecture.md
    ├── decisions/                    # ADRs
    ├── runbooks/
    ├── security.md
    ├── deployment.md
    ├── event-semantics.md
    └── performance.md
```

### Go implementation quality bar

- Consistent `context.Context` propagation, timeouts, cancellation and error handling.
- No unbounded goroutines, channels, retry loops, or queues. Use bounded worker pools and backpressure.
- Race detector and concurrent stress tests for worker and aggregation logic.
- Explicit lifecycle: startup, readiness, rebalance, shutdown, draining.
- Dependency interfaces only where needed for testing/clear separation; avoid abstractions for their own sake.
- Unit + integration tests around offset semantics, transactional boundaries, and retry safety.
- Go `gofmt`, `go vet`, `go test -race` where viable; frontend typecheck/lint/tests; Docker health checks.

---

## 14. Implementation milestones and acceptance gates

**Do not try to implement the full production platform in one unreviewable patch.** Proceed in vertically integrated increments. Each phase must build and run before starting the next.

### Phase 0 — Repo audit + implementation plan

- Inspect repository. If empty, bootstrap; if populated, map and preserve existing modules.
- Write `docs/architecture.md`, first ADRs, proposed APIs/schemas, assumptions, environment setup.
- Identify critical unknowns/risks and state functional defaults without implying performance certification.
- **Acceptance:** documented architecture and milestone checklist; `README.md` with real startup instructions.

### Phase 1 — Local runnable backbone

- Compose: reverse proxy (optional for localhost), Kafka KRaft, PostgreSQL, Go API, simple React UI.
- Baseline event envelope and schema validation, health/readiness endpoints, simple authenticated ingestion.
- Kafka publish with required ack and deterministic errors; one worker reads `incoming-events`.
- **Acceptance:** one test event is durably accepted, survives a worker restart, and appears in Kafka; no fake successful response before ack.

### Phase 2 — Configurable pipeline execution

- Tenant and schema models; admin CRUD and immutable pipeline publish/versioning.
- Basic safe operations (validate, filter/map/route) and `processed-events` publication.
- Proper offset progress and failure/DLQ paths.
- **Acceptance:** changing a published pipeline version affects newly bound inputs without breaking replay of older ones; unconfigured types rejected; worker crash/replay tested.

### Phase 3 — Delivery connectors

- HTTP and AWS Lambda adapters; deterministic delivery IDs, request signing where configured, timeouts, retries/backoff, per-destination outcome state.
- **Acceptance:** HTTP mock destination and local fake Lambda client verify retry, timeout, duplicate acknowledgment and terminal failure behavior; production AWS path remains optional until authorized.

### Phase 4 — Aggregation and checkpoints

- Dedicated aggregation consumer role, configured key/window, PostgreSQL transactional state + partition offsets, owner fencing.
- **Acceptance:** deterministic window values and successful kill/restart/rebalance/double-apply test suite. Do not claim exactly-once external delivery.

### Phase 5 — Engine-bay administration

- Real topology/config UI, live SSE status feed, metrics views, event inspection with declared retention semantics, admin auth/RBAC.
- **Acceptance:** dashboard shows *real* API/Kafka/worker/DB health and live rates; pipeline publication and error inspection work end-to-end.

### Phase 6 — Operational readiness + AWS single-node deployment

- Prometheus/OTel wiring, alerts, disk/backpressure tests, migrations, backup/restore runbook, hardened Compose/EC2 setup.
- **Acceptance:** recreate instance from documented IaC/manual steps, restore usable config/state from backups, test restart/failure recovery, and confirm internal ports are private.

### Phase 7 — Benchmark and limits

- Isolated load generator; measure steady load, burst, saturation, latency distributions, memory, disk throughput, consumer lag, checkpoint duration, retry backlog, recovery time and cost.
- **Acceptance:** publish measured throughput/latency, hardware configuration, limiting subsystem, reproducible commands, and gap to 50K/200K targets. No invented performance numbers.

### Phase 8 — Future expansion, NOT initial scope

- Multi-node Kafka / distributed consumers / multi-AZ HA; richer connector and sandboxed custom-code models; sliding windows; change-data-capture; sophisticated dashboard controls; advisory AI features. These require separate ADRs and user approval.

---

## 15. Test matrix / definition of done

Functional and failure tests should cover at minimum:

| Scenario | Expected behavior |
|---|---|
| Unknown event type | Reject with deterministic API error; do not create Kafka topic |
| Invalid schema/signature | Reject; metrics/audit as configured; do not enqueue |
| Kafka unavailable | No misleading accepted response; bounded timeout/backpressure |
| Kafka write accepted but HTTP response lost | Retry uses stable identity; downstream does not apply duplicate side effects where dedupe contract supports it |
| Processing worker crashes before output durable | Source record replayed and output eventually produced |
| Processing worker crashes after output durable | No unsafe duplicate outcome; transaction/idempotency behavior proven |
| External endpoint times out | Retryable status and bounded retry; explain ambiguous delivery success |
| Lambda asynchronous invoke acknowledged | Mark accepted by Lambda service, not necessarily executed successfully |
| Aggregator crashes just before checkpoint | Rebuild from last committed state/offset correctly |
| Aggregator crashes after checkpoint commit | No double-counting of committed offsets |
| Consumer rebalance | Fenced ownership, correct resume and no state corruption |
| Long destination outage | No unbounded in-memory growth; delivery backlog/retries visible |
| PostgreSQL outage | Explicit failure, safe pause/retry, no silent corrupted checkpoint |
| Disk exhaustion | Admission control/alerts; documented recovery rather than uncontrolled data loss |
| EC2 host failure | Service outage is explicitly expected; documented restore from persistent volumes/backups |
| Tenant A requests Tenant B data | Denied; no cross-tenant information disclosure |
| Admin changes pipeline while events in flight | Events use immutable version selected per contract |
| Monitoring high cardinality | Metrics do not contain raw event-ID labels |

**A phase is done only when code, automated tests, docs, and a repeatable demonstration agree.** A passing happy path alone is not production-ready.

---

## 16. Coding-agent operating instructions

### How to work

1. **Start by inspecting the repository and this handoff; do not invent existing files, APIs, AWS resources or achievements.**
2. Present a short phase plan and the first small executable slice. Then implement that slice. User gave broad authorization for design choices, but **not** an instruction to deploy or spend money without confirmation.
3. Document design decisions and assumptions in ADRs (`docs/decisions/`) with alternatives, rationale, trade-offs, and consequences.
4. Favor the simplest implementation satisfying the current acceptance criteria; protect clean boundaries for later scale-out.
5. Never hide a significant correctness compromise behind "MVP"; if an interim path lacks the durability guarantee, label it experimental and gate it behind configuration.
6. If source code generation is AI-assisted, explain concurrency safety, offset timing, transaction boundaries, retries, idempotency, data loss exposure and tests in clear language.
7. Keep the user informed of progress with **actual commands run, tests executed, failures seen, and remaining limitations**; do not claim results for tests not run.
8. Do not add fabricated monitoring events to the real operational UI. Demo/synthetic data must be visibly labeled and opt-in.
9. Never commit `.env`, credentials, SSH keys, AWS session tokens, or real customer data. Do not perform destructive infra/data operations without explicit approval.
10. If AWS access is eventually provided, inspect/read-only first, describe intended mutations and estimated resources/costs, obtain approval for deployment, and use least-privilege roles.

### Recommended first Codex prompt

> Read `BUILD_HANDOFF.md` and `HANDOFF.md` completely. Treat `BUILD_HANDOFF.md` as the implementation contract and the architecture image as illustrative. First inspect the repository, identify any existing code, and give a concise Phase 0/Phase 1 implementation plan with the choices you intend to make. Then implement only the minimal runnable local backbone: Docker Compose with single-node Kafka KRaft and PostgreSQL, Go ingestion API with event envelope validation and Kafka-acknowledged acceptance, a worker that reads events, basic health endpoints, and a minimal React dashboard showing *real* service health. Add tests, `.env.example`, a README with exact run commands, and an ADR documenting single-host durability limitations. Do not connect to AWS, deploy, promise throughput, or build the entire product in one pass. Explain every offset/durability decision and show actual test results.

---

## 17. Final constraints to preserve

- **Control plane vs data plane** are logical boundaries; they do not require immediate independent deployment.
- **Kafka is transport and retention, not the processor.** Go executes business logic.
- **One EC2 is a deployment constraint, not HA.** No number of on-host Kafka replicas fixes that.
- **Aggregation and delivery branch independently** from the durable processed stream.
- **Checkpoints must be crash-consistent** with partition offsets and protected against stale workers.
- **An acknowledged outgoing request is not necessarily successfully executed downstream.** Preserve the difference in statuses.
- **Do not write every event state transition to PostgreSQL without measuring and justifying it.**
- **The engine-bay dashboard is a product requirement, not decorative monitoring.**
- **No AI in the critical processing path in V1.**
- **Build functionality before benchmarking; benchmark before claiming throughput or durability.**

**Desired result:** a real, reproducible, observable, recoverable single-host event platform, with clean seams for distributed deployment later—not a diagram-shaped collection of services.
