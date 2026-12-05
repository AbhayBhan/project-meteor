# Azure demo host

A public demo and development host for the full Compose stack, including the observability overlay. GitHub deploys pushes to `main` after the checks and image build pass. See the [single-host runbook](runbooks/single-host.md) for the production path.

| Item | Value |
| --- | --- |
| Public URL | https://project-meteor.centralindia.cloudapp.azure.com |
| Subscription | Azure for Students, resource group `project-meteor_group`, region Central India |
| VM | `project-meteor`, `Standard_B2als_v2` (2 vCPU, 4 GiB RAM), Ubuntu 24.04 LTS x64, admin user `azureuser` |
| Disk | 64 GiB Premium SSD (P6), platform-managed encryption, 4 GiB swap file |
| Inbound | NSG `project-meteor-nsg`: TCP 80 and 443 from anywhere for Caddy, TCP 22 from the owner's `/32` only |
| Deployment | GitHub Actions to Azure Run Command, through managed identity `project-meteor-github-deploy` |
| Project path | `/home/azureuser/project_meteor`, a Git checkout plus a `0600` `.env` with host-generated credentials |
| Setup | [`deploy/azure/setup.sh`](../deploy/azure/setup.sh), then [`deploy/azure/deploy.sh`](../deploy/azure/deploy.sh) |

## What is public

[Caddy](../deploy/azure/Caddyfile) holds the Let's Encrypt certificate and forwards to the dashboard's Nginx. Anyone with the URL sees the dashboard and can start a bounded synthetic burst from **Overview**. The Azure overlay enables this rate-limited demo by default. Set `METEOR_DEMO_ENABLED=false` in the host `.env` to disable it. Configuration and Results require the administrator or the read-only viewer token. Share the viewer token for read-only access. General event ingestion (`/api/v1/events`), Prometheus, Kafka, and PostgreSQL are available over SSH.

Demo rate limits use the visitor address set by Caddy. Keep Caddy as the public entry point and keep the Nginx and API host ports on loopback. The shared demo allows two concurrent senders. The deployment setup rotates container logs. PostgreSQL's indexed outcomes and aggregation deduplication records require separate retention planning. [Demo limits](decisions/0011-public-demo-events.md)

Print the host's tokens:

```sh
ssh azureuser@project-meteor.centralindia.cloudapp.azure.com \
  'grep -E "^METEOR_(TENANT_ID|INGEST_TOKEN|ADMIN_TOKEN|VIEWER_TOKEN)=" ~/project_meteor/.env'
```

To send events or open Prometheus, forward the loopback ports and use the README commands against `127.0.0.1`:

```sh
ssh -N -L 8080:127.0.0.1:8080 -L 9090:127.0.0.1:9090 azureuser@project-meteor.centralindia.cloudapp.azure.com
```

## Deploy changes

A direct push or pull request merge into `main` starts the workflow. [The workflow](../.github/workflows/deploy.yml) runs `make check` and, in parallel, builds the application images on GitHub's runner from [`docker-bake.hcl`](../docker-bake.hcl). It pushes them to the public package `ghcr.io/abhaybhan/project-meteor` as `<service>-<commit SHA>`. When both jobs pass, the workflow signs in to Azure with GitHub OIDC and calls `az vm run-command invoke`. The VM checks out that exact commit and runs `deploy/azure/deploy.sh`, which pulls the images and recreates the changed containers with `up --wait`. The VM never compiles code. A failed pull leaves the running stack unchanged, and the deployed commit is recorded as `METEOR_IMAGE_TAG` in the host `.env`. Named volumes and the host `.env` are kept. Deployments run one at a time.

The workflow reads these repository variables under **Settings > Secrets and variables > Actions > Variables**. None of them is a secret. Without `AZURE_VM_NAME`, the deploy job is skipped.

| Variable | Value |
| --- | --- |
| `AZURE_CLIENT_ID` | Client ID of the `project-meteor-github-deploy` managed identity |
| `AZURE_TENANT_ID` | Directory (tenant) ID |
| `AZURE_SUBSCRIPTION_ID` | Azure for Students subscription ID |
| `AZURE_RESOURCE_GROUP` | `project-meteor_group` |
| `AZURE_VM_NAME` | `project-meteor` |

The identity's federated credential trusts only `repo:AbhayBhan@92722300/project-meteor@1475518351:ref:refs/heads/main`, which pins the owner and repository by their numeric GitHub IDs. Its only role is Virtual Machine Contributor on the `project-meteor` VM. Renaming or recreating the repository, or deploying from another branch, requires updating the federated credential.

To deploy the current `main` by hand, SSH to the VM and run the following. The workflow leaves the checkout detached at the deployed commit, so this selects `origin/main` explicitly. The images for that commit must already be on GHCR. `sh deploy/azure/deploy.sh --build` builds them on the VM instead, which is slower and competes with the running stack for CPU and memory.

```sh
cd ~/project_meteor
git fetch origin
git switch --detach origin/main
sh deploy/azure/deploy.sh
```

## Operate on the host

```sh
ssh azureuser@project-meteor.centralindia.cloudapp.azure.com
cd ~/project_meteor
C="docker compose -f compose.yaml -f deploy/observability.compose.yaml -f deploy/azure/host.compose.yaml"
$C ps -a
$C logs --tail=50 api worker caddy
curl -fsS http://127.0.0.1:8080/api/v1/health/services
docker inspect --format '{{json .Config.Healthcheck.Test}}' "$($C ps -q kafka)"
free -m
vmstat 1 4
```

The Kafka container health check should show `/usr/local/bin/kafka-ready`. It requests broker metadata. The API and workers do their own topic readiness checks. `kafka-init` should display `Exited (0)` after successful topic creation. Use `free -m` for available memory and swap use and the interval rows of `vmstat` for swap-in, swap-out, and I/O wait.

Run the README commands, such as **Send one event** and **Configure a pipeline**, from this directory after `set -a; . ./.env; set +a`. Long-running services restart after a reboot.

The 4 GiB VM acknowledged and indexed 50,000 synthetic events on 28 November 2026. The fastest stage averaged 451 acknowledgments/sec, with zero swap activity and zero restarts among the six monitored services. The sender used the private API over VM loopback. Start a repeat run with a small batch and verify its exact IDs in the outcome index before increasing the rate. [Test setup and results](performance.md#azure-50000-event-load-check)

If your home IP address changes, open the VM's **Networking** settings in the portal and edit the SSH rule's source address. Deployments do not use SSH.

## Rebuild from scratch

Create an Ubuntu 24.04 x64 VM with an SSH public key and ports 80, 443, and 22. Give its public IP a DNS name label, then run:

```sh
ssh azureuser@<ip> 'sh -s -- <dns-name>' < deploy/azure/setup.sh
ssh azureuser@<ip> 'cd ~/project_meteor && sh deploy/azure/deploy.sh'   # needs images for HEAD on ghcr.io, or add --build
```

## Cost

Everything is billed to the Azure for Students credit, which has no card attached. When the credit runs out, Azure disables the subscription and does not charge you. `B2als_v2` is outside the Students free services, so the VM uses credit for every hour it runs. The free services cover 750 hours of the 1 GiB `B2ats_v2` size and two 64 GiB P6 disks a month for the first 12 months. The static public IP has a small hourly charge. **Stop** the VM in the portal to pause compute charges. Deleting the resource group removes every resource and all data.

The 1 GiB size hit timeouts during light event traffic even with the lighter Kafka probe. [1 GiB trial results](performance.md#what-happened-on-1-gib)
