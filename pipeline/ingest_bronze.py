"""Step 1 - Land a raw file in Bronze.

Every column is stored as STRING, so schema drift (new, missing or reordered
columns) never fails the load. Each load gets a batch_id and is registered as
PENDING in bronze.batch_log for the silver promotion to pick up.

Usage:
  spark-submit ingest_bronze.py --table orders --path /opt/data/orders_v1.csv [--format csv]
"""
import argparse
import uuid

from pyspark.sql.functions import current_timestamp, lit

from common import CATALOG, get_spark, sql_str

parser = argparse.ArgumentParser(description="Metadata-driven Bronze ingestion")
parser.add_argument("--table", required=True, help="Bronze table name, e.g. orders or customers")
parser.add_argument("--path", required=True, help="Source file or folder")
parser.add_argument("--format", default="csv", choices=["csv", "json", "parquet"])
args = parser.parse_args()

batch_id = str(uuid.uuid4())
target = f"{CATALOG}.bronze.{args.table}"
spark = get_spark(f"IngestBronze_{args.table}")

spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.bronze")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {CATALOG}.bronze.batch_log (
        batch_id STRING, table_name STRING, source_file STRING,
        ingested_at TIMESTAMP, status STRING, error_summary STRING
    ) USING iceberg
""")

# 1. Read everything as STRING so nothing is lost or rejected at the door
if args.format == "csv":
    raw = spark.read.option("header", "true").option("inferSchema", "false").csv(args.path)
elif args.format == "json":
    raw = spark.read.option("primitivesAsString", "true").json(args.path)
else:
    tmp = spark.read.parquet(args.path)
    raw = tmp.select([tmp[c].cast("string").alias(c) for c in tmp.columns])

raw = (
    raw.withColumn("_batch_id", lit(batch_id))
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_file", lit(args.path))
)

# 2. Absorb schema drift: add new columns, fill missing ones with NULL, align order
if spark.catalog.tableExists(target):
    existing = spark.table(target).columns
    for c in raw.columns:
        if c not in existing:
            spark.sql(f"ALTER TABLE {target} ADD COLUMN `{c}` STRING")
    target_cols = spark.table(target).columns
    for c in target_cols:
        if c not in raw.columns:
            raw = raw.withColumn(c, lit(None).cast("string"))
    raw.select(*target_cols).writeTo(target).append()
else:
    raw.writeTo(target).tableProperty("write.spark.accept-any-schema", "true").create()

# 3. Register the batch for validation
spark.sql(f"""
    INSERT INTO {CATALOG}.bronze.batch_log
    VALUES ('{batch_id}', '{sql_str(args.table)}', '{sql_str(args.path)}', current_timestamp(), 'PENDING', NULL)
""")

print(f"[BRONZE INGESTED] table={args.table} file={args.path} batch_id={batch_id} status=PENDING")
