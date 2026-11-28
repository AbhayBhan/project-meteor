#!/bin/sh
# Rebuild and restart the checked-out commit on the Azure demo VM.
# Run as azureuser from the project root. The GitHub Actions deploy job calls it
# through Azure Run Command, which keeps only the last 4 KiB of output, so build
# logs go to a file and are shown only on failure.
# Images build before containers are replaced, so a failed build leaves the running stack as it was.
set -eu

compose="docker compose -f compose.yaml -f deploy/observability.compose.yaml -f deploy/azure/host.compose.yaml"

if [ ! -f .env ]; then
    echo '.env is missing. Run deploy/azure/setup.sh first. See docs/deployment.md.' >&2
    exit 1
fi

commit=$(git rev-parse HEAD 2>/dev/null || echo 'working-tree')
echo "Deploying $commit"
$compose config --quiet

log=$(mktemp)
trap 'rm -f "$log"' EXIT
if ! $compose build >"$log" 2>&1; then
    tail -n 40 "$log" >&2
    exit 1
fi

if ! $compose up -d --wait --wait-timeout 300 --remove-orphans >"$log" 2>&1; then
    tail -n 20 "$log" >&2
    $compose ps -a --format '{{.Service}} {{.Status}}' >&2
    exit 1
fi
$compose ps -a --format '{{.Service}} {{.Status}}'
curl -fsS http://127.0.0.1:8080/api/v1/health/ready
echo

# Keep the OS disk from filling with superseded image layers.
docker image prune -f >/dev/null
docker builder prune -f --filter until=168h >/dev/null
echo "DEPLOY_OK $commit"
