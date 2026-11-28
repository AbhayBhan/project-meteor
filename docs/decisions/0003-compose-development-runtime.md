# 0003. Docker Compose as the development runtime

## Decision

Run the same Go services and React app alongside Apache Kafka and PostgreSQL in Docker Compose. A one-shot initializer provisions the input topic after Kafka responds to an admin request. Kafka keeps automatic topic creation disabled. The API and worker start after provisioning succeeds, and the API checks only Kafka for ingestion readiness. The dashboard reports PostgreSQL and worker health separately.

Compose publishes only the HTTP API and Nginx dashboard to host loopback. Nginx serves the built React assets and resolves the API service name through Docker DNS so it can follow container replacement. Go uses explicit container listener addresses in Compose, with loopback addresses as the native defaults.

## Alternatives and consequences

Native services remain useful for debugging and the native smoke test. Compose removes the JVM and PostgreSQL tooling prerequisites from the host and gives each dependency its own startup and readiness checks. Docker consumes additional disk and memory, and its named volumes are separate from the `.local/` native data directories.

Kafka and PostgreSQL use named volumes so container replacement retains local data. One Kafka replica and one Docker host still share a single failure domain. Phase 1 remains a local development deployment. See the [single-host durability decision](0001-single-host-durability.md).
