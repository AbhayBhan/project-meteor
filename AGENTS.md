# Project Meteor

Project Meteor is a configurable event-processing platform. It uses Go for the API and workers, Kafka KRaft for retained streams, PostgreSQL for configuration and durable state, and React with TypeScript for the engine bay.

## Project references and workflow

- Use [BUILD_HANDOFF.md](BUILD_HANDOFF.md) as the implementation contract, especially the phase gates in Section 14 and the working instructions in Section 16. Read `HANDOFF.md` for history if it is present. The written contract takes precedence over any illustrative diagram.
- Use [README.md](README.md) for setup and demos, [docs/architecture.md](docs/architecture.md) for the current system, and [api/openapi.yaml](api/openapi.yaml) for the API. Record significant decisions and trade-offs in [docs/decisions/](docs/decisions/).
- Work in small end-to-end slices. Verify each milestone before advancing. Explain important Go concurrency, offset, and failure behavior in terms a TypeScript backend developer can follow. Report actual test results and any gates still open.
- The local stack has verified delivery with test doubles, crash-safe aggregation, engine-bay configuration and inspection, PostgreSQL restore, and local metrics and traces. [docs/performance.md](docs/performance.md) records a short, memory-backed local benchmark. Use measured evidence for capacity claims. EC2 deployment and recovery, live destination verification, and sustained 50K/200K events/sec testing remain production acceptance gates.

## Local runtime and data safety

- Docker Compose is the default. Native Go, Kafka, and PostgreSQL are supported for debugging through the README. Inspect the running project and its Compose files before rebuilding or restarting a service. Preserve the existing `.env` and named data volumes.
- Use `docker compose up --build -d --wait --wait-timeout 120` for the base stack. If the observability overlay is active, use `docker compose -f compose.yaml -f deploy/observability.compose.yaml` for lifecycle commands so Prometheus and the collector stay in the intended project. For a web-only change, rebuild `web` with `up --build -d --no-deps --wait web` using the active Compose files.
- The default loopback ports are `5173` for the dashboard, `8080` for the API, and `9090` for optional Prometheus. Kafka, PostgreSQL, the workers, and the OTLP collector use the private Compose network. `kafka-init` exiting with code `0` means topic provisioning succeeded.
- Keep credentials in ignored local files or the deployment secret provider. `.env.example` contains variable names and examples. Use `docker compose config --quiet` to validate configuration without printing interpolated secrets. Volume deletion, destructive data changes, paid resources, and live AWS deployment require specific authorization.

## Architecture invariants

- **Admission.** Authenticate the tenant, validate the envelope and registered payload schema, and capture the immutable published pipeline binding before writing to Kafka. Return HTTP `202` only after Kafka acknowledges the write. Keep the same tenant-scoped event ID across retries. Kafka producer idempotence and stable IDs serve different purposes.
- **Processing.** Provision topics explicitly through `scripts/topics.sh` and keep topic auto-creation disabled. The pipeline worker commits routed, filtered, or sanitized failure records together with source offsets in one Kafka transaction. Downstream consumers use `read_committed`. The Phase 1 inspection worker uses its own group and leaves offsets uncommitted for replay.
- **Delivery.** Use an independent group. Persist jobs before committing Kafka progress. Deduplicate by tenant, output ID, and route. Preserve the chosen destination revision and delivery ID across retries. Fence lease updates and distinguish asynchronous Lambda acceptance from completed delivery. Keep HTTPS egress allowlisted, check resolved addresses, and use scoped secret references for signing. Use test doubles for verification unless live destinations are explicitly in scope.
- **Aggregation.** Publish samples to a separate topic keyed by tenant, pipeline version, and aggregation key. Use PostgreSQL as the source of truth for per-partition checkpoints. Commit window changes, deduplication, and offsets in one transaction and fence stale owners by epoch. Keep the topic partition count stable for an active aggregation group.
- **Engine bay.** Wire visible controls to real API routes. Preserve tenant-scoped queries, administrator versus read-only viewer permissions, and in-memory dashboard credentials. Keep outcomes and logs free of event bodies and secrets. Inspect offset lag as an offset gap that can include Kafka transaction markers. Replay checks the exact retained input, tenant, and binding before republishing.
- **Recovery.** Single-node Kafka and its storage share one failure domain. A PostgreSQL dump covers the catalog and database state. Coordinated recovery also requires matching Kafka data and group progress. Restore into a new database for drills. See the [single-host runbook](docs/runbooks/single-host.md).

## Verification

- `make check` runs Go race tests, `go vet`, and the frontend typecheck and build. Use `gofmt` for changed Go files. The HTTPS connector tests open local sockets, so run them with the required local permissions.
- Use `make smoke` with native Kafka and PostgreSQL for the original admission and inspection path. See the README for the real-Kafka transaction crash test. PostgreSQL integration tests activated by `METEOR_TEST_DB` use an isolated test database.
- Prefer `python3 tests/disposable.py tests/phase4.py`, `python3 tests/disposable.py tests/phase5.py`, and `python3 tests/disposable.py tests/operations.py` for rebalances, replay, or recovery checks. The helper uses the built Compose images, a separate project, generated credentials, temporary storage, and outbound delivery disabled. Pause and unpause PostgreSQL to simulate an outage while keeping the test container's temporary storage intact.
- For dashboard changes, verify the running browser flow and the real API calls after rebuilding. Configuration is under `/#configuration`. Check the appropriate token role, visible controls, saved state, and service health. Leave the user's running stack and data in their intended state after checks.
