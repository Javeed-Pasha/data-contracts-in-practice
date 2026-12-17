#!/usr/bin/env bash
# Shortcut for running a pipeline script inside the Spark container.
#   ./scripts/run.sh ingest_bronze.py --table orders --path /opt/data/orders_v1.csv
#   ./scripts/run.sh promote_silver.py --table orders
#   ./scripts/run.sh inspect_tables.py --table orders
#   ./scripts/run.sh reset_tables.py
set -euo pipefail
script="$1"; shift
docker exec -i spark /opt/spark/bin/spark-submit "/opt/pipeline/${script}" "$@"
