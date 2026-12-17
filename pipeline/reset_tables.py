"""Drop all demo tables so the scenarios can be replayed from scratch.

Usage:
  spark-submit reset_tables.py
"""
from common import CATALOG, get_spark

spark = get_spark("ResetDemoTables")
for ns in ("bronze", "silver", "quarantine"):
    if spark.catalog.databaseExists(f"{CATALOG}.{ns}"):
        for t in spark.sql(f"SHOW TABLES IN {CATALOG}.{ns}").collect():
            name = f"{CATALOG}.{ns}.{t['tableName']}"
            spark.sql(f"DROP TABLE IF EXISTS {name} PURGE")
            print(f"Dropped {name}")
print("Reset complete.")
