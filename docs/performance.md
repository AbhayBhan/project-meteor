# Local benchmark, 28 November 2026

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
