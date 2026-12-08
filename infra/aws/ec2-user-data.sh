#!/bin/bash
# EC2 user data (Amazon Linux 2023, x86_64): Docker + Compose + Buildx for the Spark container.
# Code is fetched later from s3://<bucket>/artifacts/ inside a Session Manager shell.
set -euxo pipefail

dnf install -y docker git tar gzip
systemctl enable --now docker
usermod -aG docker ec2-user
id ssm-user >/dev/null 2>&1 && usermod -aG docker ssm-user || true

PLUGINS=/usr/local/lib/docker/cli-plugins
mkdir -p "$PLUGINS"
curl -fsSL https://github.com/docker/compose/releases/latest/download/docker-compose-linux-x86_64 -o "$PLUGINS/docker-compose"
BUILDX_TAG=$(curl -fsSL https://api.github.com/repos/docker/buildx/releases/latest | grep -m1 '"tag_name"' | cut -d '"' -f4)
curl -fsSL "https://github.com/docker/buildx/releases/download/${BUILDX_TAG}/buildx-${BUILDX_TAG}.linux-amd64" -o "$PLUGINS/docker-buildx"
chmod +x "$PLUGINS/docker-compose" "$PLUGINS/docker-buildx"

docker compose version
docker buildx version
