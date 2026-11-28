#!/bin/sh
# One-time setup for the Azure demo VM (Ubuntu 24.04 LTS, x64).
# From a checkout on your machine:
#   ssh azureuser@<ip> 'sh -s -- <dns-name>' < deploy/azure/setup.sh
# <dns-name> is the public IP's DNS name, for example project-meteor.centralindia.cloudapp.azure.com.
set -eu

host=${1:?Usage: setup.sh <public-dns-name>}
repo=https://github.com/AbhayBhan/project-meteor.git

# The B2ats_v2 size has 1 GiB RAM and the measured stack uses ~600 MiB.
# Swap absorbs JVM growth and image builds that run beside the live stack.
if [ ! -f /swapfile ]; then
    sudo fallocate -l 4G /swapfile
    sudo chmod 600 /swapfile
    sudo mkswap /swapfile >/dev/null
    sudo swapon /swapfile
    echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab >/dev/null
fi

# Docker Engine with the Compose and Buildx plugins from Docker's apt repository.
if ! command -v docker >/dev/null 2>&1; then
    sudo install -m 0755 -d /etc/apt/keyrings
    sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
    sudo chmod a+r /etc/apt/keyrings/docker.asc
    codename=$(. /etc/os-release && echo "$VERSION_CODENAME")
    echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu $codename stable" \
        | sudo tee /etc/apt/sources.list.d/docker.list >/dev/null
    sudo apt-get update -qq
    sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq \
        docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin git >/dev/null
fi

# Bound container logs on the finite OS disk.
sudo mkdir -p /etc/docker
printf '%s\n' '{' '  "log-driver": "json-file",' '  "log-opts": { "max-size": "10m", "max-file": "3" }' '}' \
    | sudo tee /etc/docker/daemon.json >/dev/null
sudo systemctl restart docker
sudo usermod -aG docker "$(id -un)"

# Public source checkout. GitHub Actions moves it to each deployed commit.
if [ ! -d "$HOME/project_meteor/.git" ]; then
    git clone --quiet "$repo" "$HOME/project_meteor"
fi

# Host-only configuration with fresh credentials. Never committed.
cd "$HOME/project_meteor"
if [ ! -f .env ]; then
    umask 077
    python3 - "$host" <<'PY'
import re, secrets, sys
src = open(".env.example").read()
for key in ("METEOR_POSTGRES_PASSWORD", "METEOR_INGEST_TOKEN", "METEOR_ADMIN_TOKEN", "METEOR_VIEWER_TOKEN"):
    src, n = re.subn(rf"^{key}=.*$", f"{key}={secrets.token_hex(24)}", src, flags=re.M)
    assert n == 1, key
src = src.replace("# Local example credential. Use a unique development value on shared machines.\n",
                  "# Generated on the Azure host. Keep this file private.\n")
src += f"# Public HTTPS name served by Caddy.\nMETEOR_PUBLIC_HOST={sys.argv[1]}\n"
open(".env", "w").write(src)
PY
fi
echo "Setup complete. Start the stack with: cd ~/project_meteor && sh deploy/azure/deploy.sh"
