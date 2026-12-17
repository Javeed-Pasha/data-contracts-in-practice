#!/usr/bin/env bash
# One-time setup: start the stack, migrate and bootstrap Lakekeeper,
# and register the "lakehouse" warehouse on MinIO.
set -euo pipefail
cd "$(dirname "$0")/.."

S3_ACCESS_KEY="${S3_ACCESS_KEY:-admin}"
S3_SECRET_KEY="${S3_SECRET_KEY:-password123}"

echo "==> Starting Postgres and MinIO"
docker compose up -d postgres minio minio-setup

echo "==> Migrating the Lakekeeper database"
docker compose run --rm lakekeeper migrate

echo "==> Starting Lakekeeper and Spark"
docker compose up -d lakekeeper spark

echo "==> Waiting for Lakekeeper on http://localhost:8181"
for _ in $(seq 1 60); do
  curl -sf http://localhost:8181/health >/dev/null && break
  sleep 2
done

echo "==> Bootstrapping Lakekeeper (safe to ignore 'already bootstrapped')"
curl -s -X POST http://localhost:8181/management/v1/bootstrap \
  -H "Content-Type: application/json" \
  -d '{"accept-terms-of-use": true}' || true
echo

echo "==> Registering the 'lakehouse' warehouse"
curl -s -X POST http://localhost:8181/management/v1/warehouse \
  -H "Content-Type: application/json" \
  -d "{
    \"warehouse-name\": \"lakehouse\",
    \"project-id\": \"00000000-0000-0000-0000-000000000000\",
    \"storage-profile\": {
      \"type\": \"s3\", \"bucket\": \"lakehouse\", \"region\": \"us-east-1\",
      \"endpoint\": \"http://minio:9000\", \"path-style-access\": true, \"sts-enabled\": false
    },
    \"storage-credential\": {
      \"type\": \"s3\", \"credential-type\": \"access-key\",
      \"aws-access-key-id\": \"${S3_ACCESS_KEY}\", \"aws-secret-access-key\": \"${S3_SECRET_KEY}\"
    }
  }" || true
echo

echo "==> Waiting for the Spark container to finish installing packages"
echo "    (first start downloads Iceberg jars and datacontract-cli; this can take a few minutes)"
for _ in $(seq 1 120); do
  docker exec spark test -x /opt/venv/bin/datacontract 2>/dev/null && break
  sleep 5
done

echo
echo "Ready. Lakekeeper UI: http://localhost:8181/ui/   MinIO console: http://localhost:9001"
