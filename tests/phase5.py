"""Verify the engine-bay API, live feed, viewer permissions and manual replay."""

from datetime import datetime, timezone
import json
import os
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4


def main():
    if os.getenv("COMPOSE_PROJECT_NAME", "project-meteor") == "project-meteor":
        raise ValueError("Use a disposable project with outbound destinations disabled.")

    web = "http://127.0.0.1:" + os.getenv("METEOR_DOCKER_WEB_PORT", "5173") + "/api/v1"
    api = "http://127.0.0.1:" + os.getenv("METEOR_DOCKER_API_PORT", "8080") + "/api/v1"
    tenant = os.environ["METEOR_TENANT_ID"]
    admin = os.environ["METEOR_ADMIN_TOKEN"]
    viewer = os.environ["METEOR_VIEWER_TOKEN"]
    producer = os.environ["METEOR_INGEST_TOKEN"]
    scope = f"/admin/tenants/{tenant}"
    event_type = "enginebay." + uuid4().hex
    path = f"{scope}/pipelines/{event_type}"

    def call(method, path, token, expected, payload=None):
        request = Request((api if path == "/events" else web) + path, method=method,
                          headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
                          data=None if payload is None else json.dumps(payload).encode())
        try:
            response = urlopen(request, timeout=7)
        except HTTPError as error:
            response = error
        with response:
            raw = response.read()
            assert response.code == expected, (path, response.code, raw)
            return json.loads(raw) if raw else None

    def wait(test, label):
        stop = time.monotonic() + 30
        while time.monotonic() < stop:
            if result := test():
                return result
            time.sleep(.25)
        raise AssertionError("timed out waiting for " + label)

    assert call("GET", "/admin/access", viewer, 200)["role"] == "viewer"
    assert call("PUT", f"{scope}/destinations/archive", viewer, 403, {})["code"] == "read_only"
    call("PUT", f"{scope}/destinations/archive", admin, 200, {"kind": "https", "url": "https://receiver.invalid/", "disabled": True})
    assert any(row["route"] == "archive" and row["settings"]["disabled"] for row in call("GET", f"{scope}/destinations", viewer, 200))
    call("POST", scope + "/schemas", admin, 201, {"event_type": event_type, "version": 1, "schema": {"type": "object"}})
    call("PUT", path, admin, 204, {"event_type": event_type, "schema_version": 1, "program": {
        "routes": ["archive"], "map": {"currency": "currency", "message": "message", "amount": "amount"},
        "aggregate": {"key_field": "currency", "value_field": "amount", "lateness_seconds": 30},
    }})
    call("POST", path + "/publish", admin, 201)

    def send(payload):
        eid = str(uuid4())
        call("POST", "/events", producer, 202, {
            "event_id": eid, "event_type": event_type, "schema_version": 1,
            "event_time": datetime.now(timezone.utc).isoformat(), "payload": payload,
        })
        return eid

    good = send({"currency": "INR", "amount": 2.5, "message": "engine bay test"})
    failed = send({"currency": "INR", "amount": 2.5})

    def history(eid):
        return call("GET", f"{scope}/events/{eid}", viewer, 200)

    completed = wait(lambda: (row := history(good))["outcomes"] and row["deliveries"] and row, "delivery and processing outcomes")
    assert completed["outcomes"][0]["kind"] == "processed"
    assert completed["deliveries"][0]["error_code"] == "destination_disabled"

    failure = wait(lambda: history(failed)["outcomes"], "indexed failure")[0]
    assert failure["error_code"] == "missing_mapping_field" and "payload" not in failure
    assert any(row["event_id"] == failed for row in call("GET", scope + "/failures", viewer, 200))

    replay = f"{scope}/failures/{failed}/replay"
    call("POST", replay, viewer, 403)
    call("POST", replay, admin, 202)
    wait(lambda: len(history(failed)["outcomes"] or []) >= 2, "processed replay")

    windows = wait(lambda: call("GET", f"{scope}/aggregates?pipeline={event_type}", viewer, 200), "aggregate results")
    assert len(windows) == 3 and all(row["count"] == 1 for row in windows)

    send({"currency": "USD", "amount": 3, "message": "SSE test"})
    with urlopen(web + "/health/stream", timeout=6) as stream:
        assert stream.headers.get_content_type() == "text/event-stream"
        for _ in range(14):
            line = stream.readline().decode()
            if line.startswith("data: "):
                sample = json.loads(line[6:])
                if sample["activity"]["accepted_per_second"] > 0:
                    assert len(sample["services"]) == 6 and set(sample["services"].values()) == {"healthy"}
                    break
        else:
            raise AssertionError("SSE never reported the observed ingress")
    print("PASS viewer restrictions, tenant-scoped outcomes, replay, windows, and live SSE activity")


if __name__ == "__main__":
    main()
