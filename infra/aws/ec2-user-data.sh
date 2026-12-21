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
# Latest buildx tag from the redirect target of /releases/latest. No pipe: with
# pipefail, "curl | grep -m1" fails when grep exits early (curl error 23).
BUILDX_URL=$(curl -fsSLI -o /dev/null -w '%{url_effective}' https://github.com/docker/buildx/releases/latest)
BUILDX_TAG=${BUILDX_URL##*/}
curl -fsSL "https://github.com/docker/buildx/releases/download/${BUILDX_TAG}/buildx-${BUILDX_TAG}.linux-amd64" -o "$PLUGINS/docker-buildx"
chmod +x "$PLUGINS/docker-compose" "$PLUGINS/docker-buildx"

docker compose version
docker buildx version
