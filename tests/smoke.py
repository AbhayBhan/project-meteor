"""Verify Phase 1 with a native Kafka broker and PostgreSQL."""

from contextlib import contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4


@contextmanager
def service(name, env, log):
    with log.open("w") as output:
        process = subprocess.Popen(
            [f".local/bin/engine-{name}"], env=env, stdout=output, stderr=subprocess.STDOUT
        )
        try:
            yield
            assert process.poll() is None, f"{name} exited early"
        except Exception:
            print(f"{name} log:\n{log.read_text()}", flush=True)
            raise
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                    raise


def free_addr():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{listener.getsockname()[1]}"


def call(addr, path, data=None, token=None):
    headers = {} if data is None else {"Content-Type": "application/json"}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    request = Request(f"http://{addr}/api/v1/{path}", data=data, headers=headers)
    try:
        with urlopen(request, timeout=6) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        with error:
            return error.code, json.load(error)
    except URLError:
        return 0, {}


def wait_for(check, description, timeout=25):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.2)
    raise AssertionError(f"Timed out waiting for {description}")


def observed(log):
    rows = []
    # The writer can be in the middle of appending the final line.
    for line in log.read_text().splitlines(keepends=True):
        if line.endswith("\n"):
            row = json.loads(line)
            if row["msg"] == "observed event":
                rows.append((row["event_id"], row["partition"], row["offset"]))
    return rows


def main():
    kafka = Path(os.environ["KAFKA_HOME"]) / "bin"
    broker = os.getenv("METEOR_KAFKA_BROKER", "127.0.0.1:9092")
    topic = f"meteor-smoke-{uuid4().hex}"
    api, worker = free_addr(), free_addr()
    tenant = "smoke_" + uuid4().hex
    token = os.getenv("METEOR_INGEST_TOKEN", "meteor-local-development-only")
    env = dict(
        os.environ,
        METEOR_API_ADDR=api,
        METEOR_WORKER_ADDR=worker,
        METEOR_TENANT_ID=tenant,
        METEOR_INGEST_TOKEN=token,
        METEOR_KAFKA_TOPIC=topic,
        METEOR_WORKER_MODE="observe",
        METEOR_WORKER_GROUP=topic,
    )
    subprocess.run([
        kafka / "kafka-topics.sh", "--bootstrap-server", broker, "--create", "--topic", topic,
        "--partitions", "1", "--replication-factor", "1", "--config", "retention.ms=3600000",
    ], check=True, timeout=45)

    def health():
        return call(api, "health/services")[1].get("services", {})

    def new_event():
        return {
            "event_id": str(uuid4()),
            "tenant_id": tenant,
            "event_type": "message.received",
            "schema_version": 1,
            "event_time": datetime.now(timezone.utc).isoformat(),
            "payload": {"message": "Project Meteor smoke test"},
        }

    def ingest(event, target=api):
        return call(target, "events", json.dumps(event).encode(), token)

    def accept(event):
        status, response = ingest(event)
        assert status == 202 and response["event_id"] == event["event_id"], (status, response)
        return datetime.fromisoformat(response["accepted_at"].replace("Z", "+00:00"))

    with tempfile.TemporaryDirectory(prefix="meteor-smoke-") as directory:
        logs = Path(directory)
        with service("api", env, logs / "api.log"):
            log_path = logs / "worker.log"
            first, second = new_event(), new_event()
            healthy = {name: "healthy" for name in ("api", "kafka", "worker", "postgres")}
            with service("worker", env, log_path):
                wait_for(lambda: health() == healthy, "four healthy services")
                print("PASS real API, Kafka topic, worker group and PostgreSQL probes")

                invalid = dict(first, event_type="unknown.type")
                status, response = ingest(invalid)
                assert (status, response["code"]) == (422, "unknown_event_type")
                status, response = ingest(dict(first, payload={"message": 42}))
                assert (status, response["code"]) == (422, "invalid_payload")
                print("PASS unknown event type and invalid payload rejected")

                first_ack = accept(first)
                expected = [(first["event_id"], 0, 0)]
                wait_for(lambda: observed(log_path) == expected, "first event at offset 0")

            wait_for(lambda: health().get("worker") == "unavailable", "worker outage")
            second_ack = accept(second)
            with service("worker", env, log_path):
                expected.append((second["event_id"], 0, 1))
                wait_for(lambda: observed(log_path) == expected, "both records after worker restart")
                wait_for(lambda: health() == healthy, "worker recovery")
            print("PASS worker outage visible, ingress continued, same group replayed offsets 0 and 1")

            read = subprocess.run([
                kafka / "kafka-console-consumer.sh", "--bootstrap-server", broker, "--topic", topic,
                "--from-beginning", "--max-messages", "2", "--timeout-ms", "10000",
                "--property", "print.key=true",
            ], check=True, timeout=20, capture_output=True, text=True)
            lines = read.stdout.splitlines()
            assert len(lines) == 2, read.stdout

            for line, event, ack in zip(lines, (first, second), (first_ack, second_ack)):
                key, value = line.split("\t", 1)
                stored = json.loads(value)
                binding = stored.pop("pipeline")
                assert (binding["id"], binding["version"]) == ("messages", 1)
                ingested_at = datetime.fromisoformat(stored.pop("ingested_at").replace("Z", "+00:00"))
                stored_time = datetime.fromisoformat(stored["event_time"].replace("Z", "+00:00"))
                assert key == f"{tenant}:{event['event_id']}"
                assert ingested_at <= ack
                assert stored_time == datetime.fromisoformat(event["event_time"])
                assert dict(stored, event_time=event["event_time"]) == event

            print("PASS Kafka directly returned both acknowledged records with matching identity keys")

            offline_api, offline_broker = free_addr(), free_addr()
            disconnected = dict(env, METEOR_API_ADDR=offline_api, METEOR_KAFKA_BROKER=offline_broker)
            with service("api", disconnected, logs / "offline-api.log"):
                wait_for(lambda: call(offline_api, "health/live")[0] == 200, "isolated API")
                assert call(offline_api, "health/ready")[0] == 503
                start = time.monotonic()
                status, response = ingest(new_event(), offline_api)
                assert (status, response["code"]) == (503, "kafka_unavailable")
                assert time.monotonic() - start < 5
            print("PASS unreachable Kafka produces readiness 503 and bounded ingestion 503")


if __name__ == "__main__":
    main()
