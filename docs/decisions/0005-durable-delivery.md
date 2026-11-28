# 0005. Durable delivery queue and connector boundaries

Delivery consumes committed `processed-events` in its own group. Each routed outcome creates one PostgreSQL job per logical route. The job ID is derived from tenant, output ID, and route. A Kafka offset advances only after its batch of jobs is durable. If the worker loses ownership or crashes between the two commits, replay finds the existing jobs and keeps their state.

A job pins the destination revision in effect when the processed record was created. Registering a destination does not send older records to it. A missing or disabled destination records a terminal outcome. Each attempt claims a short PostgreSQL lease with an increasing fence token. A timed-out claim can be reclaimed, and only the current lease can update the job. Bounded retries use jittered backoff. Terminal jobs drop the copied payload and retain their identity, status, and sanitized error code.

HTTPS delivery uses verified TLS on port 443, an explicit host allowlist, checked public IPs, and no redirects or environment proxies. Optional HMAC signing uses a scoped environment secret reference. The receiver can recognize a retry with `Idempotency-Key` and can acknowledge a prior delivery using HTTP 409 with `Idempotency-Replayed: true` and the matching key. A lost response remains ambiguous and can cause repeat invocation.

Lambda supports `Event` and `RequestResponse`. An asynchronous 202 records `accepted`, while a successful synchronous invocation records `delivered`. A synchronous function error is terminal. The AWS SDK uses its normal credential chain only when Lambda delivery is explicitly enabled. Local tests use a fake Lambda client.

The queue stores one row per routed output and destination and retains terminal metadata locally. This deliberately favors inspectability and a verifiable retry contract. Retention, table sizing, concurrency, and queue throughput need measurement before any production sizing commitment.
