"""Verify aggregate routing and checkpoint replay in a disposable Compose project."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import os
import subprocess
import time
from urllib.request import Request, urlopen
from uuid import uuid4


def main():
    name = os.getenv("COMPOSE_PROJECT_NAME", "project-meteor")
    if name == "project-meteor":
        raise ValueError("Use a disposable Compose project because this test scales and restarts aggregation.")

    port = os.getenv("METEOR_DOCKER_API_PORT", "8080")
    tenant = os.getenv("METEOR_TENANT_ID", "tenant_example")
    admin = os.environ["METEOR_ADMIN_TOKEN"]
    producer = os.environ["METEOR_INGEST_TOKEN"]
    event_type = "aggregate." + uuid4().hex
    catalog = f"admin/tenants/{tenant}"
    path = f"{catalog}/pipelines/{event_type}"

    def call(method, path, token, expected, body=None):
        headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json"}
        request = Request(f"http://127.0.0.1:{port}/api/v1/{path}", method=method, headers=headers,
                          data=None if body is None else json.dumps(body).encode())
        with urlopen(request, timeout=8) as response:
            assert response.status == expected, (response.status, path)
            raw = response.read()
            return json.loads(raw) if raw else None

    def compose(*args):
        return subprocess.check_output(["docker", "compose", *args], text=True, timeout=80)

    def wait(check, label):
        end = time.monotonic() + 40
        while time.monotonic() < end:
            if value := check():
                return value
            time.sleep(.3)
        raise AssertionError("timed out waiting for " + label)

    call("POST", f"{catalog}/schemas", admin, 201, {"event_type": event_type, "version": 1, "schema": {
        "type": "object", "required": ["currency", "amount"],
        "properties": {"currency": {"type": "string"}, "amount": {"type": "number"}},
    }})
    call("PUT", path, admin, 204, {"event_type": event_type, "schema_version": 1, "program": {
        "routes": [], "aggregate": {"key_field": "currency", "value_field": "amount", "lateness_seconds": 30},
    }})
    call("POST", path + "/publish", admin, 201)
    base = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(minutes=3)

    def send(seconds, amount, identifier=None):
        identifier = identifier or str(uuid4())
        call("POST", "events", producer, 202, {"event_id": identifier, "event_type": event_type, "schema_version": 1,
             "event_time": (base + timedelta(seconds=seconds)).isoformat(), "payload": {"currency": "INR", "amount": amount}})
        return identifier

    def window():
        rows = call("GET", f"{catalog}/aggregates?pipeline={event_type}", admin, 200) or []
        return next((row for row in rows if row["window_seconds"] == 60 and
                     datetime.fromisoformat(row["window_start"].replace("Z", "+00:00")) == base), None)

    send(20, 2.5)
    wait(lambda: window() and window()["count"] == 1, "first durable window")
    initial = compose("logs", "--no-color", "aggregation")
    assert '"msg":"aggregation partition assigned"' in initial

    compose("up", "-d", "--no-deps", "--no-recreate", "--scale", "aggregation=2", "--wait", "--wait-timeout", "35", "aggregation")
    wait(lambda: 'aggregation-2' in compose("logs", "--no-color", "aggregation") and
         any('"epoch":2' in line and 'partition assigned' in line for line in compose("logs", "--no-color", "aggregation").splitlines()),
         "new assignment epoch")

    duplicate = send(10, 7.5)
    send(10, 7.5, duplicate)
    send(110, 4)
    send(15, 1000)
    result = wait(lambda: (row := window()) and row["final"] and row["late_events"] == 1 and row, "final aggregate")
    assert result["count"] == 2
    assert [Decimal(result[key]) for key in ("sum", "min", "max", "average")] == [Decimal("10"), Decimal("2.5"), Decimal("7.5"), Decimal("5")]

    compose("restart", "aggregation")
    wait(lambda: any('"epoch":3' in line and 'partition assigned' in line for line in compose("logs", "--no-color", "aggregation").splitlines()),
         "checkpoint restoration on restart")
    assert window() == result
    print("PASS partitioned Kafka branch, two-member rebalance, duplicate and late-event handling, and restart checkpoint")


if __name__ == "__main__":
    main()
