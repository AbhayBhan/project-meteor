# 0001. Single-host durability and source offsets

## Context

Phase 1 runs Kafka in combined KRaft controller/broker mode on one host. The application needs an unambiguous point at which a validated request can return HTTP 202 and a way to check that records survive a consumer restart.

## Decision

- Create `incoming-events` explicitly with replication factor one, and disable broker topic auto-creation. Configure minimum in-sync replicas to one and retain Kafka data and controller metadata in the local data directory.
- Use a shared franz-go producer with its idempotent producer protocol enabled and `acks=all`. The API waits synchronously for that particular record's result. Admission, API timeouts, and the client queue are bounded. Kafka errors return HTTP 503, including ambiguous timeouts for which the caller should reuse its event ID.
- Write a tenant and event ID key into Kafka. With multiple partitions, this keeps all retries of the same identity on the same partition while the partition count is stable and spreads distinct IDs across partitions. It gives no tenant-wide ordering. Kafka producer idempotence handles eligible protocol retries within the producer session. Independent HTTP submissions can still produce duplicate records.
- The current worker only observes records and has no durable processing output. Use a dedicated group with auto-commit disabled and make no manual commits. A pending assigned batch can be abandoned during shutdown or reassignment because a later consumer can reread retained records. Once Phase 2 introduces results, it must establish durable output and a tested transaction or replay-safe contract before committing offsets. Aggregation will separately checkpoint durable state and source progress together in PostgreSQL.

## Alternatives and consequences

- An in-memory admission queue would acknowledge before Kafka and lose accepted work when the API exits. Waiting for Kafka increases request latency and ties readiness to the input topic.
- Committing after a log message would advance source progress without a durable application result. The inspection group instead replays from the beginning of retention on restart and can emit repeated log entries. Its offsets are unsuitable for tracking completed processing.
- A replicated, multi-host Kafka quorum could survive some broker losses. The current single-member ISR and single controller quorum share one failure domain. A Kafka ack confirms the record reached the leader's log according to the broker's acknowledgment policy. Host loss, disk failure, or a crash before dirty pages reach stable storage can lose acknowledged data. Retention can also remove records needed for replay. Worker restart and broker restart under normal shutdown test narrower recovery cases. Availability and disaster-recovery targets require a different deployment and separate verification.
