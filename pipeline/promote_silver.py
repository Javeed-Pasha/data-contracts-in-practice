"""Step 2 - Validate PENDING Bronze batches against the data contract.

For each PENDING batch of a table:
  * cast its columns to the contract's types (invalid values become NULL),
  * test the batch with Data Contract CLI,
  * PASS -> append the contracted columns to Silver, mark the batch PROMOTED,
  * FAIL -> copy the raw batch to the quarantine (DLQ) table with the reasons,
            mark the batch QUARANTINED. Silver is never touched.

The contract is read from contracts/<table>.yaml, so adding a new table needs
a contract file, not new code.

Usage:
  spark-submit promote_silver.py --table orders
"""
import argparse
import os
import sys

import yaml
from datacontract.data_contract import DataContract
from pyspark.sql.functions import col, current_timestamp, expr, lit

from common import CATALOG, CONTRACTS_DIR, ODCS_TO_SPARK_TYPE, get_spark, sql_str, write_iceberg

parser = argparse.ArgumentParser(description="Contract-driven Silver promotion")
parser.add_argument("--table", required=True, help="Table name; contract must be contracts/<table>.yaml")
args = parser.parse_args()

table = args.table
contract_path = os.path.join(CONTRACTS_DIR, f"{table}.yaml")
bronze, silver = f"{CATALOG}.bronze.{table}", f"{CATALOG}.silver.{table}"
dlq = f"{CATALOG}.quarantine.{table}_dlq"
batch_log = f"{CATALOG}.bronze.batch_log"

# 1. Read the contracted columns and their types from the ODCS contract
with open(contract_path) as f:
    contract = yaml.safe_load(f)
model = next((m for m in contract.get("schema", []) if m.get("name") == table), None)
if model is None:
    sys.exit(f"Schema '{table}' not found in {contract_path}")
fields = [
    (p["name"], ODCS_TO_SPARK_TYPE.get(p.get("logicalType", "string"), "STRING"))
    for p in model.get("properties", [])
]

spark = get_spark(f"PromoteSilver_{table}")
for ns in ("silver", "quarantine"):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{ns}")

if not spark.catalog.tableExists(batch_log):
    sys.exit("No batch_log yet - run ingest_bronze.py first.")

pending = spark.sql(f"""
    SELECT batch_id, source_file FROM {batch_log}
    WHERE table_name = '{sql_str(table)}' AND status = 'PENDING'
    ORDER BY ingested_at
""").collect()
if not pending:
    print(f"No PENDING batches for '{table}'.")
    sys.exit(0)

for row in pending:
    batch_id, source_file = row["batch_id"], row["source_file"]
    print(f"\n--- Validating batch {batch_id} ({source_file}) ---")
    batch_df = spark.table(bronze).filter(col("_batch_id") == batch_id)

    # 2. Cast to contract types; try_cast turns bad values into NULL so the
    #    contract's 'required' checks catch them instead of the job crashing
    staged = batch_df.select(*[
        expr(f"try_cast(`{name}` AS {spark_type})").alias(name)
        for name, spark_type in fields
        if name in batch_df.columns
    ])

    # 3. Test this batch only: expose it as a temp view named like the contract schema
    spark.sql("USE spark_catalog.default")
    staged.createOrReplaceTempView(table)
    run = DataContract(data_contract_file=contract_path, server="bronze", spark=spark).test()

    if run.has_passed():
        print(f"[CONTRACT PASSED] Promoting batch to {silver}")
        write_iceberg(staged.select(*[n for n, _ in fields]), silver)
        status, summary = "PROMOTED", "NULL"
    else:
        reasons = [
            f"[{str(c.result).split('.')[-1].upper()}] {c.name}: {c.reason}"
            for c in run.checks
            if not str(c.result).lower().endswith("passed")
        ]
        print(f"[CONTRACT FAILED] Routing batch to {dlq}")
        for r in reasons:
            print(f"  - {r}")
        dlq_df = (
            batch_df.withColumn("_quarantined_at", current_timestamp())
            .withColumn("_contract_errors", lit(" | ".join(reasons)))
        )
        write_iceberg(dlq_df, dlq, accept_any_schema=True)
        status, summary = "QUARANTINED", f"'{sql_str(' | '.join(reasons))}'"

    spark.sql(f"""
        UPDATE {batch_log} SET status = '{status}', error_summary = {summary}
        WHERE batch_id = '{batch_id}'
    """)

print(f"\n=== Batch log for '{table}' ===")
spark.table(batch_log).filter(col("table_name") == table) \
    .select("source_file", "status", "error_summary").show(truncate=80)
if spark.catalog.tableExists(silver):
    print(f"=== {silver} ===")
    spark.table(silver).show(truncate=False)
