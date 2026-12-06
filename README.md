# Project Meteor

<p align="center">
  <img src="docs/assets/project-meteor.gif" alt="Project Meteor logo" width="180" height="128">
</p>

Project Meteor ingests authenticated events into Kafka, executes versioned pipelines, and processes delivery and aggregation in separate workers. Docker Compose is the default way to run it on a development machine.

For a tour of the code and the checks to run before opening a pull request, see the [contributor guide](CONTRIBUTING.md). For table ownership, migration order, and upgrade behavior, see the [PostgreSQL schema guide](docs/database.md).

## Start with Docker Compose

Start Docker Desktop or a Docker Engine with Compose v2. Create `.env` from the project root if it does not already exist.

```sh
if [ ! -f .env ]; then cp .env.example .env; fi
```

For a new `.env`, set unique values for `METEOR_INGEST_TOKEN`, `METEOR_ADMIN_TOKEN`, and `METEOR_POSTGRES_PASSWORD` before the first startup. `openssl rand -hex 24` can generate each value. When upgrading an existing Phase 1 workspace, add `METEOR_ADMIN_TOKEN` with a new value and keep the existing PostgreSQL password. PostgreSQL sets its initial password when its volume is first initialized.

```sh
docker compose up --build -d --wait --wait-timeout 120
docker compose ps -a
```

Open [Project Meteor](http://127.0.0.1:5173). The API is at `http://127.0.0.1:8080`. Change `METEOR_DOCKER_WEB_PORT` or `METEOR_DOCKER_API_PORT` in `.env` if those host ports are in use. Kafka, PostgreSQL, and the workers are reachable on the Compose network. A small Go probe checks that Kafka returns broker metadata before `kafka-init` provisions the input, processed, failure, and aggregation topics. Ingestion readiness checks the input topic and PostgreSQL because admission reads the active pipeline from the catalog.

```sh
docker compose logs -f api worker
docker compose stop
```

Use `docker compose up -d --wait` to bring the services back. `docker compose down` removes the containers and network and keeps the named data volumes. `docker compose down -v` deletes the local Kafka and PostgreSQL data. The Compose volumes are initialized independently of any native data in `.local/`.

## Run natively

Prerequisites for the native path:

- Go 1.26 or later, Node.js 22.12 or later, npm, Python 3, and Make
- Java 17 or later and the [Apache Kafka 4.1.2 binary distribution](https://kafka.apache.org/downloads/)
- PostgreSQL 16 command-line tools (`initdb`, `pg_ctl`, `createdb`) on `PATH`

For Homebrew's PostgreSQL 16, add `$(brew --prefix postgresql@16)/bin` to `PATH`. Use a dedicated dev instance so the commands below do not touch any existing database.

Extract the Apache Kafka binary archive and point `KAFKA_HOME` to its extracted directory. Run all commands from the project root unless a command changes directories.

```sh
if [ ! -f .env ]; then cp .env.example .env; fi
set -a
. ./.env
set +a
export KAFKA_HOME=/absolute/path/to/kafka_2.13-4.1.2
make kafka
```

Keep Kafka running in that terminal. In a second terminal, configure the same `KAFKA_HOME` and run the following. Run `initdb` and `createdb` only on the first startup. This dedicated development database uses loopback-only trust authentication.

```sh
set -a
. ./.env
set +a
export KAFKA_HOME=/absolute/path/to/kafka_2.13-4.1.2
make topic
mkdir -p .local
initdb -D .local/postgres -U meteor --auth=trust
pg_ctl -D .local/postgres -l .local/postgres.log -o '-h 127.0.0.1 -p 15432' -w start
createdb -h 127.0.0.1 -p 15432 -U meteor meteor
go mod download
npm ci --prefix web
```

In two more terminals, export the `.env` variables with `set -a`, `. ./.env`, and `set +a` in each. Run one service per terminal.

```sh
make worker
```

```sh
make api
```

Start the dashboard in one more terminal. Its local dev server proxies health requests to the API at `127.0.0.1:8080`.

```sh
npm run dev --prefix web
```

Open [Project Meteor](http://127.0.0.1:5173). Native `make topic` provisions all four Kafka topics. The API initializes the PostgreSQL catalog and seeds the configured tenant's starter pipeline on first use. Run `make delivery` and `make aggregation` in separate terminals after the API becomes ready, with `.env` exported in each.

## Try a live load test in the dashboard

On the Azure demo host, open **Overview** and select **Run 1,000-event burst**. Meteor sends synthetic orders across six regions, paced at up to 200 events/sec. Follow the confirmed Kafka acknowledgments, indexed pipeline outcomes, and checkpointed samples. The demo runs in its own tenant and has zero external routes.

To try it locally, set `METEOR_DEMO_ENABLED=true` in the local `.env` and start the stack. For a native setup, export the same variable before starting the API. Two visitors can send bursts concurrently. Each client address can start up to four bursts per minute and send one at a time. The shared allowance starts with 12 bursts and gains one every two minutes. The displayed rate is measured for the current run. Use **Check progress** if a worker is still catching up.

## Send one event

With either runtime running on the default host ports, run the following. Reuse the same `event_id` if you retry this logical event.

```sh
set -a
. ./.env
set +a
curl -i http://127.0.0.1:8080/api/v1/events \
  -H "Authorization: Bearer $METEOR_INGEST_TOKEN" \
  -H 'Content-Type: application/json' \
  --data "{
    \"event_id\":\"019abce4-1a75-7ed2-a468-83dd6f2d537e\",
    \"tenant_id\":\"$METEOR_TENANT_ID\",
    \"event_type\":\"message.received\",
    \"schema_version\":1,
    \"event_time\":\"$(date -u '+%Y-%m-%dT%H:%M:%SZ')\",
    \"payload\":{\"message\":\"Hello, Project Meteor\"}
  }"
```

Expect HTTP `202` after Kafka acknowledges the input. The worker logs `processing outcome committed` with the event ID, source partition, and source offset after it commits the result. Restarting the processing worker resumes from committed offsets. Set `METEOR_WORKER_MODE=observe` for the native inspection worker, which deliberately rereads input without committing offsets.

With Compose, check the API health through the dashboard proxy and use the worker log's partition and offset to read that exact record. The following uses partition and offset `0` for the first record in a fresh stack.

```sh
curl -fsS http://127.0.0.1:5173/api/v1/health/services
docker compose logs --tail=20 worker
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic "$METEOR_KAFKA_TOPIC" \
  --partition 0 --offset 0 --max-messages 1 --timeout-ms 10000
docker compose restart worker
```

To read pipeline results and failures, use `read_committed` so open or aborted transactions are invisible.

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic "${METEOR_PROCESSED_TOPIC:-processed-events}" \
  --from-beginning --isolation-level read_committed --timeout-ms 10000
```

For a native broker, use the installed Kafka CLI and the API directly.

```sh
"$KAFKA_HOME/bin/kafka-console-consumer.sh" \
  --bootstrap-server "$METEOR_KAFKA_BROKER" --topic "$METEOR_KAFKA_TOPIC" \
  --from-beginning --max-messages 1
curl -fsS http://127.0.0.1:8080/api/v1/health/services
```

## Send a batch of events

For burst traffic, place 1 to 1,000 event envelopes with distinct IDs in a JSON array such as `events.json`. The request body can be up to 2 MiB and each event can be up to 64 KiB.

```sh
curl -i http://127.0.0.1:8080/api/v1/events/batch \
  -H "Authorization: Bearer $METEOR_INGEST_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary @events.json
```

HTTP `202` lists every event ID in `accepted` after Kafka confirms all writes. Validation errors identify the first rejected event by its zero-based `index` when available and publish no records. A Kafka `503` lists `accepted` and `unconfirmed` IDs. Retry the unconfirmed events with their original IDs. If the whole response is lost, reuse the original IDs.

## Configure a pipeline

Open [Configuration](http://127.0.0.1:5173/#configuration) in the dashboard. Unlock it with `METEOR_ADMIN_TOKEN` from `.env`, then choose a tenant. **Event schemas** lets you inspect and register schema versions. **Pipelines** lets you save drafts, configure filters, mappings and routes, and publish, pause, resume, or inspect published versions. Use **Lock configuration** to clear the token from the dashboard's memory.

The loopback admin API also accepts `METEOR_ADMIN_TOKEN` directly. Each tenant can register immutable JSON Schema versions and publish one pipeline for an event type and schema version. Draft updates leave the active version in place until publication. Pausing a pipeline blocks new admissions for its binding. Previously accepted events keep their published snapshot.

```sh
set -a
. ./.env
set +a
ADMIN="http://127.0.0.1:${METEOR_DOCKER_API_PORT:-8080}/api/v1/admin/tenants/$METEOR_TENANT_ID"
curl -fsS "$ADMIN/pipelines" -H "Authorization: Bearer $METEOR_ADMIN_TOKEN"
curl -fsS -X PUT "$ADMIN/pipelines/messages" \
  -H "Authorization: Bearer $METEOR_ADMIN_TOKEN" -H 'Content-Type: application/json' \
  --data '{"event_type":"message.received","schema_version":1,"program":{"map":{"text":"message"},"routes":["archive"]}}'
curl -fsS -X POST "$ADMIN/pipelines/messages/publish" -H "Authorization: Bearer $METEOR_ADMIN_TOKEN"
```

Programs validate the payload against the registered schema, optionally filter by exact string equality, optionally copy fields with `map` (output name to top-level input name), and attach logical route names. Every accepted input gets a routed, filtered, or sanitized failure outcome. Phase 1 records without an explicit binding appear in `failed-events` with `unbound_legacy_record` and a source pointer. Their originals remain in the input topic until Kafka retention removes them.

To verify versioned execution against the running Compose stack, export `.env` as above and run `python3 tests/phase2.py`. This creates a synthetic schema and pipeline for the configured tenant, stages events across two versions, and restarts the local worker. The catalog entries and Kafka records remain for inspection.

To run the real Kafka crash test in Compose, use Go 1.26 or later on a host with the same CPU architecture as your Docker engine. The test uses isolated topics and kills its own test worker process.

```sh
mkdir -p .local/bin
GOOS=linux CGO_ENABLED=0 go test -c -o .local/bin/phase2-crash.test ./internal/kafka
docker compose run --rm --no-deps -e METEOR_TXN_TEST_BROKER=kafka:9092 \
  -v "$PWD/.local/bin/phase2-crash.test:/tmp/phase2-crash.test:ro" \
  --entrypoint /tmp/phase2-crash.test worker -test.v -test.run '^TestCrashBeforeSourceCommit$'
```

For a native broker, use `METEOR_TXN_TEST_BROKER=127.0.0.1:9092 go test -v ./internal/kafka -run '^TestCrashBeforeSourceCommit$'`. See the [Phase 2 decision](docs/decisions/0004-versioned-pipelines.md) for the transaction and replay model.

## Delivery, aggregation, and inspection

In **Configuration**, save a **Destination** with the same route name as a pipeline output. HTTPS hosts must be listed in `METEOR_DELIVERY_HTTP_HOSTS`. Put signing keys in the ignored `.delivery.env` file using `METEOR_DESTINATION_SECRET_` names and enter the variable name in the configuration. For Lambda, configure the deployment credential provider and set `METEOR_DELIVERY_ENABLE_LAMBDA=true` before starting delivery. The default local stack uses no outbound destinations.

Enable **Aggregation** in a pipeline draft and select the transformed grouping field, an optional numeric value, and allowed lateness. Publish the draft, then read the 1-minute, 5-minute, and 1-hour windows in **Results**. Results also lets administrators inspect indexed processing and delivery outcomes and replay eligible retained failures using their original version. Set a distinct `METEOR_VIEWER_TOKEN` in `.env` to give someone read-only access to the local catalog and results.

Overview streams service checks, offset lag, and 10-second activity rates every two seconds. Offset lag includes Kafka transaction marker gaps. Event inspection indexes committed processing outcomes after the delivery consumer reads them. It retains up to 50 visible outcomes per lookup and may omit events processed before indexing was introduced. It keeps no event bodies. The local outcome and delivery tables currently retain metadata until maintenance, so size and monitor them before extended use.

```sh
python3 tests/disposable.py tests/phase4.py
python3 tests/disposable.py tests/phase5.py
```

These checks use the images from `docker compose up --build` and run with temporary Kafka and PostgreSQL storage, test credentials, free localhost ports, and outbound delivery disabled.

## Local operations and benchmark

Start the optional Prometheus and OpenTelemetry Collector services alongside the local stack.

```sh
docker compose -f compose.yaml -f deploy/observability.compose.yaml up --build -d --wait
docker compose -f compose.yaml -f deploy/observability.compose.yaml logs --tail=30 otel-collector
```

[Prometheus](http://127.0.0.1:9090) scrapes dependency checks, measured 10-second activity rates, and offset lag. The collector receives OTLP traces from the API and workers and logs local trace summaries. The overlay defaults to full trace sampling for local checks. Set `METEOR_TRACE_SAMPLE_RATE` between `0` and `1` to sample less. Use the same Compose files when stopping this stack.

```sh
python3 tests/disposable.py tests/operations.py
python3 tests/disposable.py tests/benchmark.py --events 600 --concurrency 8 32
```

The restore drill verifies an archive against a separate database and tests PostgreSQL outage recovery. The bounded benchmark reports Kafka-acknowledged ingress, HTTP response latency, projection drain time, and post-load container and offset samples. [Local benchmark](docs/performance.md#local-benchmark) · [Azure 50,000-event check](docs/performance.md#azure-50000-event-load-check) · [Azure one-second batch burst](docs/performance.md#azure-one-second-batch-burst) · [Single-host runbook](docs/runbooks/single-host.md)

## Native tests and shutdown

```sh
make check
make smoke
```

`make check` runs Go tests with the race detector, `go vet`, and the dashboard typecheck/build. `make smoke` requires running native Kafka and PostgreSQL plus exported `.env` and `KAFKA_HOME`. It provisions a synthetic test tenant and Kafka topic and runs its own API and inspection worker on temporary ports to verify acknowledgment, validation, and Phase 1 inspection replay. The smoke topic expires its event records under its retention policy.

To stop a native run, use Ctrl+C for Kafka, the Go services, and the dashboard. Stop the native database with `pg_ctl -D .local/postgres -w stop`. The data directories remain under `.local/` for subsequent starts.

See the [architecture and milestone checklist](docs/architecture.md), [OpenAPI contract](api/openapi.yaml), [single-host durability decision](docs/decisions/0001-single-host-durability.md), and [Azure demo host](docs/deployment.md).

## License

Project Meteor is licensed under the [Apache License 2.0](LICENSE).
