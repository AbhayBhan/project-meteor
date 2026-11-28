# Azure demo host

A public demo of the full Compose stack, including the observability overlay. Every push to `main` that passes `make check` is deployed to it. It is not a production or benchmark host. See the [single-host runbook](runbooks/single-host.md) for the production path.

| Item | Value |
| --- | --- |
| Public URL | https://project-meteor.centralindia.cloudapp.azure.com |
| Subscription | Azure for Students, resource group `project-meteor_group`, region Central India |
| VM | `project-meteor`, `Standard_B2ats_v2` (2 vCPU, 1 GiB RAM), Ubuntu 24.04 LTS x64, admin user `azureuser` |
| Disk | 64 GiB Premium SSD (P6), platform-managed encryption, 4 GiB swap file |
| Inbound | NSG `project-meteor-nsg`: TCP 80 and 443 from anywhere for Caddy, TCP 22 from the owner's `/32` only |
| Deployment | GitHub Actions to Azure Run Command, through managed identity `project-meteor-github-deploy` |
| Project path | `/home/azureuser/project_meteor`, a Git checkout plus a `0600` `.env` with host-generated credentials |
| Setup | [`deploy/azure/setup.sh`](../deploy/azure/setup.sh), then [`deploy/azure/deploy.sh`](../deploy/azure/deploy.sh) |

## What is public

[Caddy](../deploy/azure/Caddyfile) holds the Let's Encrypt certificate and forwards to the dashboard's Nginx. Anyone with the URL sees the dashboard, Overview, and service health. Configuration and Results require the administrator or the read-only viewer token. Share the viewer token for read-only access. Event ingestion (`/api/v1/events`), Prometheus, Kafka, and PostgreSQL are not exposed. Use SSH for them.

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

Push to `main`. [The workflow](../.github/workflows/deploy.yml) runs `make check` and, in parallel, builds the application images on GitHub's runner from [`docker-bake.hcl`](../docker-bake.hcl). It pushes them to the public package `ghcr.io/abhaybhan/project-meteor` as `<service>-<commit SHA>`. When both jobs pass, the workflow signs in to Azure with GitHub OIDC and calls `az vm run-command invoke`. The VM checks out that exact commit and runs `deploy/azure/deploy.sh`, which pulls the images and recreates the changed containers with `up --wait`. The 1 GiB VM never compiles code. A failed pull leaves the running stack unchanged, and the deployed commit is recorded as `METEOR_IMAGE_TAG` in the host `.env`. Named volumes and the host `.env` are kept. Pull requests run only the checks. Deployments run one at a time. Use **Run workflow** on the Actions tab to redeploy the current `main`.

The workflow reads these repository variables under **Settings > Secrets and variables > Actions > Variables**. None of them is a secret. Without `AZURE_VM_NAME`, the deploy job is skipped.

| Variable | Value |
| --- | --- |
| `AZURE_CLIENT_ID` | Client ID of the `project-meteor-github-deploy` managed identity |
| `AZURE_TENANT_ID` | Directory (tenant) ID |
| `AZURE_SUBSCRIPTION_ID` | Azure for Students subscription ID |
| `AZURE_RESOURCE_GROUP` | `project-meteor_group` |
| `AZURE_VM_NAME` | `project-meteor` |

The identity's federated credential trusts only `repo:AbhayBhan/project-meteor:ref:refs/heads/main`. Its only role is Virtual Machine Contributor on the `project-meteor` VM. Renaming the repository or branch requires updating the federated credential.

To deploy by hand, SSH to the VM and run `cd ~/project_meteor && git pull && sh deploy/azure/deploy.sh`. The images for that commit must already be on ghcr.io. `sh deploy/azure/deploy.sh --build` builds them on the VM instead, which is slow on a 1 GiB VM.

## Operate on the host

```sh
ssh azureuser@project-meteor.centralindia.cloudapp.azure.com
cd ~/project_meteor
C="docker compose -f compose.yaml -f deploy/observability.compose.yaml -f deploy/azure/host.compose.yaml"
$C ps -a
$C logs --tail=50 api worker caddy
```

Run the README commands, such as **Send one event** and **Configure a pipeline**, from this directory after `set -a; . ./.env; set +a`. Long-running services restart after a reboot.

If your home IP address changes, open the VM's **Networking** settings in the portal and edit the SSH rule's source address. Deployments do not use SSH.

## Rebuild from scratch

Create an Ubuntu 24.04 x64 VM with an SSH public key and ports 80, 443, and 22. Give its public IP a DNS name label, then run:

```sh
ssh azureuser@<ip> 'sh -s -- <dns-name>' < deploy/azure/setup.sh
ssh azureuser@<ip> 'cd ~/project_meteor && sh deploy/azure/deploy.sh'   # needs images for HEAD on ghcr.io, or add --build
```

## Cost

Everything is billed to the Azure for Students credit, which has no card attached. When the credit runs out, Azure disables the subscription and does not charge you. The portal listed the VM at ₹0.5116 per hour. The Students free services cover 750 `B2ats_v2` hours and two 64 GiB P6 disks a month for the first 12 months. The static public IP has a small hourly charge. **Stop** the VM in the portal to pause compute charges. Deleting the resource group removes every resource and all data.
