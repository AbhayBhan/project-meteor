"""Run a local test in a separate Compose project with temporary storage."""

import os
from pathlib import Path
from secrets import token_hex
import socket
import subprocess
import sys


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return str(listener.getsockname()[1])


def main():
    if len(sys.argv) < 2:
        raise SystemExit("usage: python3 tests/disposable.py tests/<check>.py [arguments]")

    root = Path(__file__).resolve().parent.parent
    web_port = free_port()
    api_port = free_port()
    while web_port == api_port:
        api_port = free_port()

    env = dict(
        os.environ,
        COMPOSE_PROJECT_NAME="meteor-test-" + token_hex(5),
        COMPOSE_FILE=os.pathsep.join(["compose.yaml", "tests/compose.tmpfs.yaml"]),
        COMPOSE_PROFILES="",
        METEOR_DOCKER_API_PORT=api_port,
        METEOR_DOCKER_WEB_PORT=web_port,
        METEOR_ADMIN_TOKEN=token_hex(24),
        METEOR_INGEST_TOKEN=token_hex(24),
        METEOR_VIEWER_TOKEN=token_hex(24),
        METEOR_POSTGRES_PASSWORD=token_hex(24),
        METEOR_TENANT_ID="disposable_test",
        METEOR_AGGREGATION_CHECKPOINT="300ms",
        METEOR_DELIVERY_ENABLE_LAMBDA="false",
        METEOR_DELIVERY_HTTP_HOSTS="",
        AWS_EC2_METADATA_DISABLED="true",
    )
    try:
        subprocess.run(
            ["docker", "compose", "up", "--no-build", "-d", "--wait", "--wait-timeout", "90"],
            env=env,
            cwd=root,
            check=True,
        )
        subprocess.run([sys.executable, *sys.argv[1:]], env=env, cwd=root, check=True)
    finally:
        subprocess.run(["docker", "compose", "down"], env=env, cwd=root, check=True)


if __name__ == "__main__":
    main()
