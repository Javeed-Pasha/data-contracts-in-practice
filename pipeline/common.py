"""Shared settings for the pipeline scripts.

Connection details come from environment variables (set in docker-compose.yml),
with defaults that match the local demo stack.
"""
import os

from pyspark.sql import SparkSession

CATALOG = "lakekeeper"
CONTRACTS_DIR = os.getenv("CONTRACTS_DIR", "/opt/contracts")

ODCS_TO_SPARK_TYPE = {
    "string": "STRING",
    "number": "DOUBLE",
    "integer": "BIGINT",
    "boolean": "BOOLEAN",
    "date": "DATE",
    "timestamp": "TIMESTAMP",
}


def get_spark(app_name: str) -> SparkSession:
    """Spark session wired to the Lakekeeper Iceberg REST catalog and MinIO."""
    c = f"spark.sql.catalog.{CATALOG}"
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(c, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{c}.type", "rest")
        .config(f"{c}.uri", os.getenv("ICEBERG_REST_URI", "http://lakekeeper:8181/catalog"))
        .config(f"{c}.warehouse", os.getenv("ICEBERG_WAREHOUSE", "lakehouse"))
        .config(f"{c}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"{c}.s3.endpoint", os.getenv("S3_ENDPOINT", "http://minio:9000"))
        .config(f"{c}.s3.path-style-access", "true")
        .config(f"{c}.s3.access-key-id", os.getenv("S3_ACCESS_KEY", "admin"))
        .config(f"{c}.s3.secret-access-key", os.getenv("S3_SECRET_KEY", "password123"))
        .config(f"{c}.s3.region", os.getenv("S3_REGION", "us-east-1"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def write_iceberg(df, table: str, accept_any_schema: bool = False) -> None:
    """Append to an Iceberg table, creating it on the first run."""
    spark = df.sparkSession
    if spark.catalog.tableExists(table):
        writer = df.writeTo(table)
        if accept_any_schema:
            writer = writer.option("mergeSchema", "true")
        writer.append()
    else:
        writer = df.writeTo(table)
        if accept_any_schema:
            writer = writer.tableProperty("write.spark.accept-any-schema", "true")
        writer.create()


def sql_str(value: str) -> str:
    """Escape a value for a single-quoted SQL literal."""
    return value.replace("'", "''")
