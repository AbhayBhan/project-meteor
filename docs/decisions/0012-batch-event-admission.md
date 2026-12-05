# 0012. Batch event admission

The 50,000-request Azure test reached the network stack within one second. The API returned 47,133 busy responses, 79 catalog errors, and 2,788 Kafka-backed acceptances. Individual HTTP requests repeated authentication, a database lookup, and compilation of the same JSON Schema.

The private batch endpoint accepts an array of up to 1,000 distinct event IDs and 2 MiB. The API reads the bounded body before validation so CPU-heavy work can proceed after the TCP connection has sent its data. It authenticates once, validates every envelope and payload, and resolves the current published binding once per tenant, event type, and schema version in the request. Concurrent requests queued for the same key within five milliseconds share a PostgreSQL query. The API closes that group before starting the query, so a request arriving during an existing read uses a fresh read. A cancellation affects only the caller, and the shared query has a three-second deadline. A batch that resolves its binding before a publish or pause may finish with that snapshot.

A process-wide cache holds up to 256 successfully compiled schemas by their exact document bytes. Large schemas are compiled on demand. The cache also serves worker revalidation of retained records.

The batch publishes individually keyed Kafka records with the existing immutable binding in each record. The shared producer batches across concurrent requests within bounded byte and record limits. Kafka callbacks report each confirmation. A partial result returns the confirmed and unconfirmed IDs so callers can retry only ambiguous events. A late acknowledgment or lost response can still cause a retry to append another input with the same tenant-scoped ID.

The worker uses larger bounded Kafka transactions and commits outcomes with source offsets. Delivery sends its outcome and job writes to PostgreSQL in one batch inside the existing transaction. The job insert resolves the destination revision at the event's processing time in the same statement. Delivery still commits Kafka progress after the database transaction succeeds.

The batch route has its own bounded request concurrency. It reduces HTTP and database overhead for senders that can group events. The single-event API still serves clients that send one event at a time. Fresh test topics can use `METEOR_PIPELINE_PARTITIONS` to measure parallel processing with distinct worker transactional IDs. Existing topic layouts and aggregation assignments require separate migration planning.
