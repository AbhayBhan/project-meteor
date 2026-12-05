"""Small closed-loop benchmark for a disposable Project Meteor stack."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from http.client import HTTPConnection
import json
import math
import os
import platform
import subprocess
import time
from uuid import uuid4


def percentile(values, proportion):
    values = sorted(values)
    return round(values[max(0, math.ceil(len(values) * proportion) - 1)], 2) if values else None


def compose(*args):
    return subprocess.check_output(["docker", "compose", *args], text=True, timeout=20).strip()


def dbcount():
    return int(compose("exec", "-T", "postgres", "sh", "-c", 'exec psql -At -U "$POSTGRES_USER" -d "$POSTGRES_DB" '
                       "-c 'SELECT count(*) FROM meteor_event_outcomes WHERE kind = $$processed$$'"))


def settled_snapshot():
    ids = compose("ps", "-q", "api", "worker", "delivery", "aggregation", "postgres", "kafka").splitlines()
    stats = subprocess.check_output(["docker", "stats", "--no-stream", "--format",
                                     "{{json .}}", *ids], text=True, timeout=20)
    memory = [{"service": row["Name"].split("-")[-2], "memory": row["MemUsage"], "cpu": row["CPUPerc"]}
              for row in (json.loads(line) for line in stats.splitlines() if line)]
    connection = HTTPConnection("127.0.0.1", int(os.environ["METEOR_DOCKER_API_PORT"]), timeout=5)
    try:
        connection.request("GET", "/api/v1/health/services")
        response = connection.getresponse()
        assert response.status == 200
        activity = json.loads(response.read())["activity"]
    finally:
        connection.close()
    return {"post_load_container_sample": memory, "post_load_offset_lag": activity.get("offset_lag", {})}


def sample(events, concurrency, port, token):
    before = dbcount()
    payload = {"message": "m" * 1000}
    event_time = datetime.now(timezone.utc).isoformat()
    headers = {"Content-Type": "application/json", "Authorization": "Bearer " + token}

    def send(worker):
        results = []
        connection = HTTPConnection("127.0.0.1", port, timeout=10)
        try:
            for _ in range(worker, events, concurrency):
                body = json.dumps({"event_id": str(uuid4()), "event_type": "message.received", "schema_version": 1,
                                   "event_time": event_time, "payload": payload}).encode()
                started = time.perf_counter()
                connection.request("POST", "/api/v1/events", body, headers)
                response = connection.getresponse()
                response.read()
                results.append((response.status, (time.perf_counter() - started) * 1000))
        finally:
            connection.close()
        return results

    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=concurrency) as workers:
        measured = [item for group in workers.map(send, range(concurrency)) for item in group]
    elapsed = time.perf_counter() - started
    codes = Counter(status for status, _ in measured)
    latencies = [duration for status, duration in measured if status == 202]

    target = before + codes[202]
    while dbcount() < target:
        if time.perf_counter() - started > 60:
            raise TimeoutError("the processing projection did not catch up")
        time.sleep(.2)
    aggregate_elapsed = time.perf_counter() - started
    return {
        "requests": events, "concurrency": concurrency, "status_counts": dict(codes),
        "ack_seconds": round(elapsed, 3), "ack_per_second": round(codes[202] / elapsed, 1),
        "ack_ms": {"p50": percentile(latencies, .5), "p95": percentile(latencies, .95), "p99": percentile(latencies, .99)},
        "accepted_to_projection_drained_seconds_from_start": round(aggregate_elapsed, 3),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=600)
    parser.add_argument("--concurrency", type=int, nargs="+", default=[8, 32])
    args = parser.parse_args()

    if os.getenv("COMPOSE_PROJECT_NAME", "project-meteor") == "project-meteor":
        raise ValueError("Use tests/disposable.py for the benchmark.")
    if not 1 <= args.events <= 10000 or any(not 1 <= value <= 64 for value in args.concurrency):
        raise ValueError("Use 1 to 10000 events and concurrency from 1 to 64.")

    print(json.dumps({"host": platform.platform(), "host_logical_cpus": os.cpu_count(), "docker": json.loads(subprocess.check_output(
        ["docker", "info", "--format", '{"cpus":{{.NCPU}},"memory_bytes":{{.MemTotal}}}'], text=True))}), flush=True)

    for concurrency in args.concurrency:
        result = sample(args.events, concurrency, int(os.environ["METEOR_DOCKER_API_PORT"]), os.environ["METEOR_INGEST_TOKEN"])
        print(json.dumps(result), flush=True)
    print(json.dumps(settled_snapshot()), flush=True)


if __name__ == "__main__":
    main()
