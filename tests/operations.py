"""Backup and restore drill for an isolated Compose PostgreSQL volume."""

import os
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4


def main():
    if os.getenv("COMPOSE_PROJECT_NAME", "project-meteor") == "project-meteor":
        raise ValueError("Use a scratch Compose project for the restore drill.")

    tenant = os.environ["METEOR_TENANT_ID"]
    assert tenant == "disposable_test"

    def query(database, sql):
        return subprocess.check_output(["docker", "compose", "exec", "-T", "postgres", "sh", "-c",
                                        'exec psql -At -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$1" -c "$2"',
                                        "sh", database, sql], text=True, timeout=15).strip()

    with TemporaryDirectory(prefix="meteor-restore-") as directory:
        archive = Path(directory, "meteor.dump")
        subprocess.run(["sh", "scripts/backup-postgres.sh", archive], check=True, timeout=30)
        assert archive.stat().st_size > 0 and archive.stat().st_mode & 0o077 == 0
        subprocess.run(["sh", "scripts/restore-postgres.sh", archive, "meteor_restore_drill"], check=True, timeout=30)
        statements = [
            "SELECT count(*) FROM meteor_migrations",
            "SELECT count(*) FROM meteor_pipelines WHERE tenant_id='disposable_test' AND active_version=1",
            "SELECT count(*) FROM meteor_aggregate_checkpoints",
            "SELECT count(*) FROM meteor_delivery_jobs",
        ]
        for sql in statements:
            assert query("meteor", sql) == query("meteor_restore_drill", sql), sql
        assert query("meteor_restore_drill", statements[1]) == "1"

        existing = subprocess.run(["sh", "scripts/restore-postgres.sh", archive, "meteor_restore_drill"],
                                  capture_output=True, timeout=10)
        assert existing.returncode != 0
    print("PASS PostgreSQL archive protected, restored into a new database, and refused to overwrite an existing database")

    url = "http://127.0.0.1:" + os.environ["METEOR_DOCKER_API_PORT"] + "/api/v1"

    def call(path, payload=None):
        request = Request(url + path, json.dumps(payload).encode() if payload else None, headers={
            "Authorization": "Bearer " + os.environ["METEOR_INGEST_TOKEN"], "Content-Type": "application/json",
        })
        try:
            response = urlopen(request, timeout=6)
        except HTTPError as error:
            response = error
        with response:
            return response.code, json.load(response)

    def wait(check, label):
        deadline = time.monotonic() + 35
        while time.monotonic() < deadline:
            if check():
                return
            time.sleep(.4)
        raise AssertionError("timed out waiting for " + label)

    def send():
        return call("/events", {"event_id": str(uuid4()), "event_type": "message.received", "schema_version": 1,
                                "event_time": datetime.now(timezone.utc).isoformat(), "payload": {"message": "outage drill"}})

    subprocess.run(["docker", "compose", "pause", "postgres"], check=True, timeout=30)
    try:
        wait(lambda: call("/health/services")[1].get("services", {}).get("postgres") == "unavailable", "database outage health")
        assert call("/health/ready")[0] == 503
        status, result = send()
        assert status == 503 and result["code"] == "catalog_unavailable"
    finally:
        subprocess.run(["docker", "compose", "unpause", "postgres"], check=True, timeout=30)

    wait(lambda: len(statuses := call("/health/services")[1].get("services", {})) == 6 and
         set(statuses.values()) == {"healthy"}, "six healthy services after database resumes")
    assert send()[0] == 202
    print("PASS PostgreSQL outage rejected new admission and the local stack recovered after the database resumed")


if __name__ == "__main__":
    main()
