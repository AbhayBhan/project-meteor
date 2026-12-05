"""Exercise pipeline version binding and committed outcomes against local Compose."""

from datetime import datetime, timezone
import json
import os
import subprocess
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4


def compose(*args):
    return subprocess.run(["docker", "compose", *args], text=True, capture_output=True, check=True, timeout=30).stdout


def wait(check):
    deadline = time.monotonic() + 35
    while time.monotonic() < deadline:
        try:
            if check():
                return
        except URLError:
            pass
        time.sleep(0.3)
    raise AssertionError("condition did not become true before timeout")


def main():
    port = os.getenv("METEOR_DOCKER_API_PORT", "8080")
    tenant = os.getenv("METEOR_TENANT_ID", "tenant_example")
    producer = os.environ["METEOR_INGEST_TOKEN"]
    admin = os.environ["METEOR_ADMIN_TOKEN"]
    event_type = "phase2." + uuid4().hex
    catalog = f"admin/tenants/{tenant}"
    pipeline = f"{catalog}/pipelines/{event_type}"

    def call(method, path, token, status, body=None):
        headers = {"Authorization": "Bearer " + token}
        data = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(body).encode()
        request = Request(f"http://127.0.0.1:{port}/api/v1/{path}", data=data, headers=headers, method=method)
        try:
            response = urlopen(request, timeout=6)
        except HTTPError as error:
            response = error
        with response:
            raw = response.read()
            result = json.loads(raw) if raw else None
            assert response.code == status, (method, path, response.code, result)
            return result

    def submit(payload, status):
        event = {
            "event_id": str(uuid4()), "tenant_id": tenant, "event_type": event_type, "schema_version": 1,
            "event_time": datetime.now(timezone.utc).isoformat(), "payload": payload,
        }
        response = call("POST", "events", producer, status, event)
        if status == 202:
            assert response["event_id"] == event["event_id"]
            return event["event_id"]
        return response["code"]

    def put_draft(program):
        call("PUT", pipeline, admin, 204, {"event_type": event_type, "schema_version": 1, "program": program})

    assert call("GET", f"{catalog}/pipelines", producer, 401)["code"] == "unauthorized"
    assert submit({}, 422) == "unknown_event_type"

    schema = {"event_type": event_type, "version": 1, "schema": {
        "type": "object", "required": ["category", "original"], "additionalProperties": False,
        "properties": {field: {"type": "string"} for field in ("category", "original", "extra")},
    }}
    call("POST", f"{catalog}/schemas", admin, 201, schema)
    assert call("POST", f"{catalog}/schemas", admin, 409, schema)["code"] == "conflict"

    initial = {"map": {"text": "original"}, "routes": ["old"]}
    put_draft(initial)
    assert submit({"category": "keep", "original": "before"}, 422) == "pipeline_unavailable"
    assert call("POST", pipeline + "/publish", admin, 201)["version"] == 1
    assert submit({"original": "missing category"}, 422) == "invalid_payload"
    print("PASS admin authorization, append-only schemas, and admission validation", flush=True)

    compose("stop", "worker")
    try:
        old = submit({"category": "keep", "original": "before"}, 202)
        new = {"filter": {"field": "category", "equals": "keep"}, "map": {"text": "extra"}, "routes": ["new"]}
        put_draft(new)
        assert call("GET", pipeline + "/versions/1", admin, 200) == initial
        assert call("POST", pipeline + "/publish", admin, 201)["version"] == 2
        call("POST", pipeline + "/pause", admin, 204)
        assert submit({"category": "keep", "original": "paused", "extra": "unused"}, 422) == "pipeline_unavailable"
        call("POST", pipeline + "/resume", admin, 204)
        latest = submit({"category": "keep", "original": "after", "extra": "mapped"}, 202)
        filtered = submit({"category": "drop", "original": "filtered"}, 202)
        failed = submit({"category": "keep", "original": "mapping source missing"}, 202)
    finally:
        compose("start", "worker")

    def committed():
        logs = compose("logs", "--since=5m", "--no-log-prefix", "worker")
        return all(any(eid in line and "processing outcome committed" in line for line in logs.splitlines())
                   for eid in (old, latest, filtered, failed))

    def records(topic, ids):
        output = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh",
                         "--bootstrap-server", "kafka:9092", "--topic", topic, "--partition", "0",
                         "--offset", "earliest", "--isolation-level", "read_committed", "--timeout-ms", "3000")
        results = [json.loads(line) for line in output.splitlines() if line.startswith("{")]
        matched = [record for record in results if record.get("event_id") in ids]
        assert len(matched) == len(ids), matched
        return {record["event_id"]: record for record in matched}

    wait(committed)
    processed = os.getenv("METEOR_PROCESSED_TOPIC", "processed-events")
    failure_topic = os.getenv("METEOR_FAILED_TOPIC", "failed-events")
    output = records(processed, {old, latest, filtered})
    assert (output[old]["pipeline_version"], output[old]["routes"], output[old]["payload"]) == (1, ["old"], {"text": "before"})
    assert (output[latest]["pipeline_version"], output[latest]["routes"], output[latest]["payload"]) == (2, ["new"], {"text": "mapped"})
    assert output[filtered]["outcome"] == "filtered" and "routes" not in output[filtered]

    dead = records(failure_topic, {failed})[failed]
    assert dead["code"] == "missing_mapping_field" and not {"payload", "program", "schema"} & dead.keys()
    print("PASS backlogged events used their bound versions, and filter and sanitized DLQ outcomes committed", flush=True)

    compose("restart", "worker")
    wait(lambda: call("GET", "health/services", producer, 200)["services"]["worker"] == "healthy")
    assert records(processed, {old, latest, filtered}) == output
    assert records(failure_topic, {failed})[failed] == dead
    print("PASS worker restart did not republish committed outcomes", flush=True)


if __name__ == "__main__":
    main()
