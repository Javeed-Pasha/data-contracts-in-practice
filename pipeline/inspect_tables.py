"""Show Bronze, Silver, quarantine and batch-log contents for one table,
plus Iceberg snapshot history (time travel).

Usage:
  spark-submit inspect_tables.py --table orders
"""
import argparse

from pyspark.sql.functions import col

from common import CATALOG, get_spark

parser = argparse.ArgumentParser()
parser.add_argument("--table", required=True)
table = parser.parse_args().table

spark = get_spark(f"Inspect_{table}")


def show(title, name, **kw):
    if spark.catalog.tableExists(name):
        print(f"\n=== {title}: {name} ===")
        spark.table(name).show(truncate=kw.get("truncate", 60))
    else:
        print(f"\n=== {title}: {name} (not created yet) ===")


show("Bronze (raw, all STRING)", f"{CATALOG}.bronze.{table}")
show("Silver (contract-approved)", f"{CATALOG}.silver.{table}", truncate=False)
show("Quarantine / DLQ", f"{CATALOG}.quarantine.{table}_dlq")

log = f"{CATALOG}.bronze.batch_log"
if spark.catalog.tableExists(log):
    print(f"\n=== Batch log ({table}) ===")
    spark.table(log).filter(col("table_name") == table) \
        .select("ingested_at", "source_file", "status", "error_summary").show(truncate=80)

bronze = f"{CATALOG}.bronze.{table}"
if spark.catalog.tableExists(bronze):
    print(f"\n=== Bronze snapshot history (Iceberg time travel) ===")
    snaps = spark.sql(f"SELECT committed_at, snapshot_id, operation FROM {bronze}.snapshots ORDER BY committed_at")
    snaps.show(truncate=False)
    first = snaps.first()["snapshot_id"]
    print(f"=== Bronze as of the first snapshot ({first}) ===")
    spark.sql(f"SELECT * FROM {bronze} VERSION AS OF {first}").show(truncate=60)
