#!/bin/bash
# Tạo bucket trên storage chuẩn S3 (idempotent)
set -euo pipefail

S3="aws --endpoint-url ${S3_ENDPOINT}"

echo "[minio-init] Waiting for object storage at ${S3_ENDPOINT} ..."
for i in $(seq 1 30); do
  if ${S3} s3 ls > /dev/null 2>&1; then
    break
  fi
  if [ "$i" -eq 30 ]; then
    echo "[minio-init] Storage not reachable, giving up." >&2
    exit 1
  fi
  sleep 2
done

for bucket in ${S3_BUCKETS}; do
  if ${S3} s3api head-bucket --bucket "${bucket}" > /dev/null 2>&1; then
    echo "[minio-init] Bucket '${bucket}' already exists"
  else
    echo "[minio-init] Creating bucket '${bucket}'"
    ${S3} s3 mb "s3://${bucket}"
  fi
done

echo "[minio-init] Current buckets:"
${S3} s3 ls
echo "[minio-init] Done."
