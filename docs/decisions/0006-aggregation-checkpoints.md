# 0006. Partitioned event-time aggregation

An optional `aggregate` block in a published pipeline reads a string key and an optional decimal value from the transformed payload. The pipeline transaction writes the sample to `aggregation-events` alongside `processed-events`. A malformed sample creates a sanitized failure record while the independently routed output remains available to delivery.

The derived topic is partitioned by tenant, pipeline version, and aggregation key. Keep its partition count stable while processing. Each aggregation group member obtains a new PostgreSQL owner epoch when assigned a partition and seeks to that partition's database checkpoint. If a checkpointed offset falls outside Kafka retention, the worker surfaces the fetch failure. Operators must recover retained data or explicitly initialize a new aggregation group.

The worker collects up to 128 samples or waits for the checkpoint interval, 10 seconds by default. One PostgreSQL transaction locks and fences each partition, applies incremental updates and deduplication, and advances all affected offsets. Kafka group membership coordinates assignment. PostgreSQL is the recovery source of truth. PostgreSQL rollback handles death before a commit. Death after a commit starts at the stored next offset.

The three UTC tumbling windows are 1 minute, 5 minutes, and 1 hour. The watermark for a key is its maximum observed event time minus the published lateness allowance. An event older than the watermark increments the late count and leaves the windows unchanged. A window becomes final when the watermark reaches its end. Idle keys do not advance their watermark. Decimal values are exact up to 18 integral and 6 fractional digits. A count-only pipeline omits the numeric field.

The first version uses bounded batches and normalized PostgreSQL tables. It retains a row per output identity for deduplication and per key-window for results. The local configuration needs measured sizing and retention before high-volume deployment.
