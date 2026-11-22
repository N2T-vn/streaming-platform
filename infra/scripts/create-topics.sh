#!/bin/bash
# Tạo Kafka topic từ biến TOPICS="tên:partitions tên:partitions ..." (idempotent)
set -euo pipefail

BIN=/opt/kafka/bin

for entry in ${TOPICS}; do
  name="${entry%%:*}"
  partitions="${entry##*:}"
  echo "[kafka-init] Creating topic '${name}' (partitions=${partitions}, retention.ms=${TOPIC_RETENTION_MS})"
  "${BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP_SERVER}" \
    --create --if-not-exists \
    --topic "${name}" \
    --partitions "${partitions}" \
    --replication-factor 1 \
    --config "retention.ms=${TOPIC_RETENTION_MS}"
done

echo "[kafka-init] Current topics:"
"${BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP_SERVER}" --list
echo "[kafka-init] Done."
