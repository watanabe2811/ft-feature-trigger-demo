#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../.env" 2>/dev/null || true

PACKAGES=(
  "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
  "org.apache.hadoop:hadoop-aws:3.3.4"
  "com.amazonaws:aws-java-sdk-bundle:1.12.262"
)
PACKAGES_STR=$(IFS=","; echo "${PACKAGES[*]}")

spark-submit \
  --master "local[*]" \
  --packages "${PACKAGES_STR}" \
  --conf "spark.hadoop.fs.s3a.endpoint=${MINIO_ENDPOINT:-http://localhost:9000}" \
  --conf "spark.hadoop.fs.s3a.access.key=${MINIO_ACCESS_KEY:-minioadmin}" \
  --conf "spark.hadoop.fs.s3a.secret.key=${MINIO_SECRET_KEY:-minioadmin}" \
  --conf "spark.hadoop.fs.s3a.path.style.access=true" \
  --conf "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem" \
  --conf "spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider" \
  --conf "spark.sql.streaming.checkpointLocation=s3a://checkpoints/feature-pipeline/" \
  "${SCRIPT_DIR}/run.py" "$@"
