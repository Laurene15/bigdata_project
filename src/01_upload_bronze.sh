#!/usr/bin/env bash
# Upload the raw ECB CSV to the bronze layer of the Onyxia S3 bucket.
set -euo pipefail

BUCKET="${KUBERNETES_NAMESPACE:?Load the Onyxia S3 profile first}"
ENDPOINT="${AWS_ENDPOINT_URL:-https://${AWS_S3_ENDPOINT}}"
LOCAL_FILE="data/eurofxref-hist.csv"
TARGET="s3://${BUCKET}/bronze/eurofxref/eurofxref-hist.csv"

if [ ! -f "$LOCAL_FILE" ]; then
  echo "Missing $LOCAL_FILE, download it first (see README)." >&2
  exit 1
fi

aws s3 cp "$LOCAL_FILE" "$TARGET" --endpoint-url "$ENDPOINT"
echo "Uploaded to $TARGET"
aws s3 ls "s3://${BUCKET}/bronze/eurofxref/" --endpoint-url "$ENDPOINT"