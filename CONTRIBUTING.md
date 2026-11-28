# Contributing to Project Meteor

Use Docker Compose for the full stack. Go 1.26 or later and Node.js 24 match the project’s Go baseline and frontend CI. Python 3 runs the integration scripts. Follow the local setup to create a private `.env` and start the dashboard, API, Kafka, and PostgreSQL. [Local setup](README.md#start-with-docker-compose)

```sh
npm ci --prefix web
make check
```

## Follow one event through the code

1. **Admission.** `cmd/engine-api` wires the handler to PostgreSQL and Kafka. `internal/ingress` authenticates the request, validates the envelope, binds a published pipeline through `internal/catalog`, and waits for Kafka before returning `202`. [API entry point](cmd/engine-api/main.go) · [Ingestion handler](internal/ingress/ingress.go) · [Schema and pipeline binding](internal/catalog/binding.go)
2. **Processing.** `cmd/engine-worker` starts the pipeline processor. `internal/pipeline` interprets the stored program. The processor commits its Kafka outputs and the source offsets together. [Pipeline execution](internal/pipeline/execute.go) · [Kafka transaction](internal/kafka/processor.go)
3. **Delivery and aggregation.** Delivery reads processing outcomes and commits PostgreSQL jobs before advancing its Kafka offsets. Aggregation reads its own topic and saves window state and the next Kafka offset in one PostgreSQL transaction. [Delivery consumer](internal/delivery/consumer.go) · [Aggregation checkpoints](internal/aggregation/store.go)
4. **Inspection.** The dashboard reads health, configuration, and results through the Go API. The admin handlers are grouped by resource. The overview and configuration editors have separate frontend entry points. [Admin API](internal/admin) · [Overview](web/src/overview.tsx) · [Configuration UI](web/src/configuration) · [OpenAPI contract](api/openapi.yaml)

Shared Kafka environment defaults live in `internal/config`. Go process startup, signal handling, and HTTP shutdown live in `internal/service`. Database startup and migrations live in `internal/postgres`, with business queries in the package that owns the data. [Kafka settings](internal/config/config.go) · [Service lifecycle](internal/service) · [Database guide](docs/database.md)

## Verify a change

- Run `gofmt` on changed Go files and `make check` for Go race tests, `go vet`, and the frontend build. The HTTPS delivery tests start a loopback server.
- Use a disposable Compose project for changes to event processing, replay, aggregation, or recovery. Build the images once with `docker compose build`, then run the applicable checks. The helper uses generated credentials and temporary storage. [Integration and recovery commands](README.md#delivery-aggregation-and-inspection)
- Check dashboard changes through `/#configuration` with the appropriate role. Verify the browser action, API response, and saved state. See the database guide for testing a migration against both an empty database and an older schema. [PostgreSQL schema guide](docs/database.md#adding-a-migration)

Keep changes focused on one flow or failure boundary. In a pull request, describe what changed, how you verified it, and any effect on API compatibility, stored data, or Kafka offsets. Record significant design decisions in the project’s ADRs. [Decisions](docs/decisions) · [V1 acceptance gates](docs/implementation-plan.md#14-implementation-milestones-and-acceptance-gates)
