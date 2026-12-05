#!/bin/sh
# Deploy the checked-out commit on the Azure demo VM.
# Run as azureuser from the project root. GitHub Actions calls it through Azure Run
# Command after pushing this commit's images to ghcr.io, so the VM only pulls them.
# Run Command keeps only the last 4 KiB of output, so step logs go to a file and are
# shown only on failure.
#
#   sh deploy/azure/deploy.sh           pull this commit's images and restart what changed
#   sh deploy/azure/deploy.sh --build   build the images on the VM instead (slow on a small VM)
set -eu

compose="docker compose -f compose.yaml -f deploy/observability.compose.yaml -f deploy/azure/host.compose.yaml"

if [ ! -f .env ]; then
    echo '.env is missing. Run deploy/azure/setup.sh first. See docs/deployment.md.' >&2
    exit 1
fi

commit=$(git rev-parse HEAD)
echo "Deploying $commit"

# The shell value overrides .env for this run. It is recorded in .env only after success.
export METEOR_IMAGE_TAG="$commit"
$compose config --quiet

log=$(mktemp)
trap 'rm -f "$log"' EXIT

if [ "${1:-}" = "--build" ]; then
    get="$compose build"
else
    get="$compose pull --quiet"
fi

if ! $get >"$log" 2>&1; then
    tail -n 40 "$log" >&2
    echo "Could not get images for $commit. Has GitHub Actions pushed them?" >&2
    exit 1
fi

if ! $compose up -d --no-build --wait --wait-timeout 300 --remove-orphans >"$log" 2>&1; then
    tail -n 20 "$log" >&2
    $compose ps -a --format '{{.Service}} {{.Status}}' >&2
    exit 1
fi

# Keep manual compose commands on the images that are now running.
if grep -q '^METEOR_IMAGE_TAG=' .env; then
    sed -i "s/^METEOR_IMAGE_TAG=.*/METEOR_IMAGE_TAG=$commit/" .env
else
    printf 'METEOR_IMAGE_TAG=%s\n' "$commit" >> .env
fi

$compose ps -a --format '{{.Service}} {{.Status}}'
curl -fsS http://127.0.0.1:8080/api/v1/health/ready
echo

# Remove superseded images and old build cache from the OS disk.
docker image prune -af >/dev/null
docker builder prune -f --filter until=168h >/dev/null
echo "DEPLOY_OK $commit"
