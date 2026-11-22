#!/bin/bash
# Tạo Kafka topic (idempotent: chạy lại nhiều lần không lỗi)
set -euo pipefail

BIN=/opt/kafka/bin

create_topic() {
  local name="$1"
  echo "[kafka-init] Creating topic '${name}' (partitions=${TOPIC_PARTITIONS}, retention.ms=${TOPIC_RETENTION_MS})"
  "${BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP_SERVER}" \
    --create --if-not-exists \
    --topic "${name}" \
    --partitions "${TOPIC_PARTITIONS}" \
    --replication-factor 1 \
    --config "retention.ms=${TOPIC_RETENTION_MS}"
}

create_topic "${TOPIC_RAW}"
create_topic "${TOPIC_AGGREGATED}"

echo "[kafka-init] Current topics:"
"${BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP_SERVER}" --list
echo "[kafka-init] Done."
