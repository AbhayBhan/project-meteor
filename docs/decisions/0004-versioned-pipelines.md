# 0004. Versioned pipeline admission and transactional execution

## Admission and configuration

PostgreSQL stores tenants, append-only JSON Schemas, editable drafts, and append-only published versions. Publishing locks the pipeline row, inserts the next version, and updates the active pointer in one transaction. Each combination of tenant, event type, and schema version can have one pipeline. This makes admission routing deterministic. Draft edits and pause/resume never rewrite an existing version.

The API looks up the active program and schema in one PostgreSQL statement, validates the payload, and copies the immutable version and definitions into the accepted Kafka record. It still returns HTTP 202 only after the broker acknowledges that input record. The worker revalidates the payload using the snapshot and can finish accepted work during a catalog outage. This costs extra Kafka bytes, schema compilation, and one catalog query per accepted event. A future optimization could use immutable references and bounded caches with a replay-safe lookup policy. These defaults need measurement under load.

Admin mutations require a separate local platform credential. Schemas cannot load file or network references. The ingress credential still authorizes the configured local tenant. Provisioning independent credentials and richer RBAC are follow-on control-plane work. Catalog mutations currently emit structured audit events to the API logs.

## Execution and recovery

The fixed order is schema validation, optional equality filter, optional field mapping, then logical routing. Filtered inputs record a durable filtered outcome with no routes. Deterministic processing errors publish to `failed-events` with a stable error code and source position. The failure record carries no payload. Broker failures abort the batch so the source work can retry from committed offsets.

Kafka transactions commit the routed, filtered, or failed records together with the input group's offsets. The worker uses a stable transactional ID to fence its former session when it restarts. Each concurrent worker must have its own transactional ID. After an aborted or unresolved transaction, the worker exits and Compose starts a fresh session. Consumers on processed and failure topics must use `read_committed`. A crash after staging outputs leaves them invisible to those consumers. The replacement can then recover the source without duplicating the committed outcome for that offset.

A Kafka key uses the tenant and event ID to preserve same-identity ordering while the topic's partition count stays fixed. The logical output ID also includes the pipeline ID and version. Separate HTTP retries with a stable event ID can still append several input records. Later delivery needs to use stable output and delivery IDs for idempotency.

The processing group starts at the earliest retained offset on first use. Phase 1 records lack a pipeline binding, so the worker records `unbound_legacy_record` in the failure topic and retains a pointer to the original input. This avoids assigning historical records to a pipeline that was created after they were accepted. Phase 1 inspection mode remains available for native debugging.

The broker still uses one replica on one host. Transactional publication gives atomic visibility of outcomes and source progress on that broker. Host, storage, and retention limitations remain as documented in the [single-host durability decision](0001-single-host-durability.md).
