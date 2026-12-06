#!/bin/bash
# Khởi tạo bucket lakehouse (chạy MỘT lần, bằng tài khoản có quyền quản trị).
# Idempotent: chạy lại không lỗi và không thay đổi dữ liệu.
#
# Dùng: AWS_REGION=ap-southeast-1 ./infra/aws/bootstrap-s3.sh agristream-lakehouse-<suffix>
set -euo pipefail

BUCKET="${1:?Cần tên bucket, ví dụ agristream-lakehouse-abc123}"
REGION="${AWS_REGION:-ap-southeast-1}"

echo "[bootstrap] Bucket: ${BUCKET} (region ${REGION})"

if aws s3api head-bucket --bucket "${BUCKET}" 2>/dev/null; then
  echo "[bootstrap] Bucket đã tồn tại"
else
  aws s3api create-bucket --bucket "${BUCKET}" --region "${REGION}" \
    --create-bucket-configuration "LocationConstraint=${REGION}"
  echo "[bootstrap] Đã tạo bucket"
fi

echo "[bootstrap] Chặn truy cập công khai"
aws s3api put-public-access-block --bucket "${BUCKET}" \
  --public-access-block-configuration \
  "BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true"

echo "[bootstrap] Mã hóa mặc định SSE-S3"
aws s3api put-bucket-encryption --bucket "${BUCKET}" \
  --server-side-encryption-configuration \
  '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'

echo "[bootstrap] Lifecycle: xóa dữ liệu CI sau 1 ngày, dọn multipart upload dở dang sau 1 ngày"
aws s3api put-bucket-lifecycle-configuration --bucket "${BUCKET}" \
  --lifecycle-configuration '{
    "Rules": [
      {"ID": "expire-ci", "Status": "Enabled", "Filter": {"Prefix": "ci/"},
       "Expiration": {"Days": 1}},
      {"ID": "abort-incomplete-uploads", "Status": "Enabled", "Filter": {"Prefix": ""},
       "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 1}}
    ]
  }'

echo "[bootstrap] Xong. Bước tiếp theo: tạo IAM user/role theo infra/aws/README.md"
