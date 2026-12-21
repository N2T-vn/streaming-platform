#!/bin/bash
# First boot of the Spark EC2 (Amazon Linux 2023, x86_64). Appended to user data by spark_ec2.tf,
# after /etc/agristream/deploy.env is written. Log: /var/log/cloud-init-output.log
set -euxo pipefail
# shellcheck disable=SC1091
source /etc/agristream/deploy.env
export HOME=/root

# --- Docker, Compose, Buildx (same as infra/aws/ec2-user-data.sh) ---------------------------
dnf install -y docker git tar gzip
systemctl enable --now docker
usermod -aG docker ec2-user
id ssm-user >/dev/null 2>&1 && usermod -aG docker ssm-user || true

PLUGINS=/usr/local/lib/docker/cli-plugins
mkdir -p "$PLUGINS"
curl -fsSL --retry 5 https://github.com/docker/compose/releases/latest/download/docker-compose-linux-x86_64 -o "$PLUGINS/docker-compose"
BUILDX_URL=$(curl -fsSLI -o /dev/null -w '%{url_effective}' https://github.com/docker/buildx/releases/latest)
BUILDX_TAG=${BUILDX_URL##*/}
curl -fsSL --retry 5 "https://github.com/docker/buildx/releases/download/${BUILDX_TAG}/buildx-${BUILDX_TAG}.linux-amd64" -o "$PLUGINS/docker-buildx"
chmod +x "$PLUGINS/docker-compose" "$PLUGINS/docker-buildx"
docker compose version

# --- code ------------------------------------------------------------------------------------
APP=/opt/agristream/app
mkdir -p "$APP"
aws s3 cp "s3://${BUCKET}/${CODE_KEY}" /opt/agristream/code.tar.gz --region "$AWS_REGION"
tar xzf /opt/agristream/code.tar.gz -C "$APP"
cd "$APP"

# .env = .env.example with the values of this deployment (credentials come from the instance role).
OVERRIDE='LAKEHOUSE_BUCKET|LAKEHOUSE_PREFIX|AWS_REGION|MSK_BOOTSTRAP_SERVERS|KAFKA_AUTH|PIPELINE_STORAGE_ROOT|WEB_STORAGE_ROOT|REGION_MIN_FARMS|TOPICS|BIND_IP|AWS_ACCESS_KEY_ID|AWS_SECRET_ACCESS_KEY|WEB_KAFKA_ENABLED'
grep -vE "^(${OVERRIDE})=" .env.example > .env
cat >> .env <<EOF

# --- written by Terraform user data (broker: ${BROKER}) ---
AWS_REGION=${AWS_REGION}
LAKEHOUSE_BUCKET=${BUCKET}
LAKEHOUSE_PREFIX=${LAKEHOUSE_PREFIX}
MSK_BOOTSTRAP_SERVERS=${BOOTSTRAP}
KAFKA_AUTH=${KAFKA_AUTH}
PIPELINE_STORAGE_ROOT=s3
WEB_STORAGE_ROOT=s3
WEB_KAFKA_ENABLED=true
REGION_MIN_FARMS=${REGION_MIN_FARMS}
TOPICS=${TOPICS}
BIND_IP=127.0.0.1
AWS_ACCESS_KEY_ID=
AWS_SECRET_ACCESS_KEY=
EOF
chown -R ec2-user:ec2-user /opt/agristream

# Shortcut used by Session Manager shells and cloudbench (SSM Run Command).
cat > /usr/local/bin/agristream-compose <<'SCRIPT'
#!/bin/bash
cd /opt/agristream/app && exec docker compose -f infra/docker-compose.yml --env-file .env -p streaming "$@"
SCRIPT
chmod +x /usr/local/bin/agristream-compose
COMPOSE=/usr/local/bin/agristream-compose

# --- topics (MSK: auto.create.topics.enable=false; the Kafka EC2 creates its own) -------------
if [ "$CREATE_TOPICS" = "true" ]; then
  $COMPOSE build generator
  for attempt in $(seq 1 20); do
    if $COMPOSE run --rm generator --sink kafka --create-topics --topics-only --replication-factor 2; then
      break
    fi
    echo "topic creation failed (attempt $attempt), retrying in 30 s"
    sleep 30
  done
fi

# --- pipeline + dashboard ----------------------------------------------------------------------
if [ "$START_PIPELINE" = "true" ]; then
  # Services named explicitly: the local kafka/kafka-ui containers (no profile) are not started.
  SERVICES="s1-bronze s2-silver b1-gold b2-region web"
  for attempt in 1 2 3; do  # the Spark image build downloads ~400 MB from Maven Central
    # shellcheck disable=SC2086  # word splitting of $SERVICES is intended
    if $COMPOSE up -d --build $SERVICES; then
      break
    fi
    echo "compose up failed (attempt $attempt), retrying in 30 s"
    sleep 30
  done
  $COMPOSE ps
fi
date -u +%Y-%m-%dT%H:%M:%SZ > /opt/agristream/boot-done
echo "agristream: first boot finished"
