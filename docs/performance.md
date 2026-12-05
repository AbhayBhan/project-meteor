# Project Meteor performance checks

## Local benchmark

Run on 28 November 2026.

The benchmark ran from an arm64 Mac with eight logical CPUs. Docker Desktop allocated four CPUs and 4.805 GiB of memory to its VM. The temporary Compose project used one Kafka broker with replication factor one, one input partition, PostgreSQL, and temporary filesystems for Kafka and PostgreSQL. Each event carried a 1,000-character message. The worker ran the starter pipeline, and the delivery consumer indexed its result and recorded the unconfigured route. The test used one persistent HTTP connection per client and made the next request after receiving the previous response.

```sh
python3 tests/disposable.py tests/benchmark.py --events 2400 --concurrency 4 16 64
```

| Concurrent clients | HTTP 202 responses | Acks/s | Ack p50 | Ack p95 | Ack p99 | All outcomes indexed from start |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 2,400 | 283.3 | 13.15 ms | 16.22 ms | 19.86 ms | 8.590 s |
| 16 | 2,400 | 1,156.3 | 13.24 ms | 16.22 ms | 41.48 ms | 2.173 s |
| 64 | 2,400 | 3,848.7 | 14.24 ms | 23.92 ms | 30.42 ms | 1.325 s |

All 7,200 requests returned `202`. The fastest point acknowledged its 2,400 requests in 0.624 seconds. The post-load offset gaps were zero for pipeline and aggregation and one for delivery. The lag measure includes Kafka transaction markers. After the load, Kafka used 414.8 MiB and PostgreSQL 115.4 MiB. The API, pipeline, delivery, and aggregation processes used 20.85, 10.28, 11.99, and 5.855 MiB respectively. These figures are post-load samples rather than peak memory measurements.

The fastest sampled rate is about 13 times below the 50,000/s average target and 52 times below the 200,000/s peak target. This short, memory-backed local run measures HTTP admission and indexing. Sustained storage throughput, the saturation point, real destination workloads, aggregation-heavy traffic, and EC2 sizing remain to be measured.

## Azure 50,000-event load check

On 28 November 2026, the Azure development stack running commit `d80180b` acknowledged 50,000 of 50,000 requests with HTTP `202` and indexed exactly one processed outcome for each submitted event ID. The full run took **132.94 seconds**, from the start of sending through final indexing and verification. The fastest stage averaged **450.61 acknowledgments/sec** over 45,000 events.

- **Host.** Central India, `Standard_B2als_v2`, 2 vCPUs, 4 GiB RAM, Ubuntu 24.04 x64, and a 64 GiB P6 managed disk. Kafka and PostgreSQL used the existing persistent Compose volumes. The single Kafka broker used one input partition and replication factor one. The Azure deployment included Prometheus, the OpenTelemetry collector, and the Go Kafka readiness probe.
- **Workload.** A Python sender on the VM called `POST /api/v1/events` over loopback with a unique ID and a 1,000-character synthetic message in each request. It reused HTTP connections, paced submissions at the stage cap, and checked indexing between stages. The published `messages` pipeline was at version 1 with aggregation disabled. The delivery worker indexed every result and recorded 50,000 `destination_unconfigured` jobs.

| Events in stage | Rate cap (events/s) | Concurrent clients | HTTP 202 | Acks/s | Ack p95 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 40 | 4 | 100 | 37.20 | 22.89 ms |
| 900 | 100 | 6 | 900 | 99.59 | 15.18 ms |
| 4,000 | 200 | 10 | 4,000 | 195.97 | 14.94 ms |
| 45,000 | 500 | 16 | 45,000 | 450.61 | 22.63 ms |

Across all stages, acknowledgment latency was 11.30 ms p50, 21.97 ms p95, and 35.41 ms p99. These latencies measure the HTTP response after Kafka acknowledgment. PostgreSQL verification joined the exact expected set of IDs to the outcome index and found zero missing IDs and zero duplicate outcomes. The run ID was `meteor-4g-50k-92e962e4`.

All six monitored services were healthy at every recorded check and recorded zero restarts. The VM recorded zero swap-ins and swap-outs. Three one-second samples during the fastest stage showed 91–94% CPU use and 1% I/O wait. The VM had about 2.45 GiB of available memory after the test. Pipeline and aggregation offset gaps returned to zero and the delivery gap returned to its pre-run value of one. Offset gap measurements can include Kafka transaction markers.

The run exercised admission, pipeline processing, and outcome indexing on the development configuration. The final stage used a rate-capped sender. Maximum sustainable throughput, sustained 50,000 and 200,000 events/sec, aggregation under load, live destination delivery, and EC2 capacity and recovery remain open.

## Azure one-second batch burst

On 5 December 2026, the batch ingestion path handled a burst of **50,000 events** on the same Azure `Standard_B2als_v2` VM with 2 vCPUs, 4 GiB RAM, and a 64 GiB P6 disk. The test stack used its own disk-backed Compose volumes, one Kafka input partition, and one pipeline worker. The public demo stack ran alongside it. The VM-local load generator opened 50 private HTTP connections before the burst and submitted one request of 1,000 events per connection. Each event carried a 1,000-character synthetic message. The test used the starter pipeline with aggregation disabled and no configured destinations.

| Measurement | Result |
| --- | ---: |
| Event requests sent | 50,000 across 50 HTTP requests |
| Last batch confirmed by the receiving TCP stack | 0.756 s from burst start |
| Kafka-confirmed events | 50,000 |
| HTTP 429 / 503 responses | 0 / 0 |
| Successful HTTP responses observed within one second | 0 |
| Last successful HTTP response | 3.206 s from burst start |
| PostgreSQL outcomes | 50,000, with zero missing or duplicate event IDs |
| Final verification with pipeline and delivery gaps at baseline | 32.326 s from burst start |
| Service restarts | 0 |

The generator used Linux's TCP send queue to confirm arrival at the target socket and counted successful HTTP responses separately. It sent each event once and verified the exact expected IDs against the outcome index. The run ID was `e5ef7519`.

A repeat run on the same VM, `c59b28ec`, wrote all 50,000 events at the sender in 19 ms and confirmed 49,000 at the receiving TCP stack within one second. Kafka confirmed all 50,000 by 3.616 s, with zero HTTP 429 or 503 responses. PostgreSQL verified all 50,000 exact IDs by 32.88 s with zero missing or duplicate outcomes and zero service restarts. These runs show that one-second receipt varies on this configuration. Same-second Kafka confirmation, sustained 50,000 events/sec, and the individual-request workload remain open.

## What happened on 1 GiB

The earlier `Standard_B2ats_v2` VM showed Kafka broker-to-controller heartbeat timeouts before the first test event. During the attempted ramp, three one-second samples showed 62–96% I/O wait while Linux was actively swapping. The pipeline worker stopped and restarted seven times after Kafka transaction failures. Delivery stopped and restarted six times after job claim or queue deadlines. The test stopped after attempting 1,100 unique IDs. PostgreSQL indexed 1,097 of them, including 32 whose clients received `503` after Kafka acknowledgment timed out. Three IDs remained unconfirmed.

The former Docker health check ran `kafka-topics.sh --list` every 30 seconds. Two idle checks showed that its Java process could reach 107 MiB of resident memory while the broker alone had about 390–400 MiB in swap. Three direct invocations of the replacement Go probe against the same broker used under 8 MiB of peak resident memory. The Go probe requests Kafka broker metadata, and `kafka-init` still creates the topics before ingestion readiness checks their leaders.

With the Go probe and the original broker heap, a 100-event run returned 100 acknowledgments and indexed all 100 events, with one pipeline worker restart. A trial with a 128 MiB initial and 256 MiB maximum broker heap reduced Kafka's swap footprint and still hit two catalog timeouts in the first 50 attempts. The original 256–512 MiB heap was restored. The final 1 GiB trial, capped at five events/sec, stopped after 50 attempts with 28 HTTP `202` responses and 30 indexed outcomes. Both the pipeline and delivery workers restarted. These trials informed the move to 4 GiB. [Azure deployment guide](deployment.md)
