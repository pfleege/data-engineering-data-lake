"""Add audit columns (when, and from which file) to bronze."""

import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from common import *
from pyspark.sql import functions as F

spark = get_spark()


def with_audit(df):
    """Add three columns that let you trace every row back to its origin."""
    return (df
        .select("*", F.col("_metadata.file_name").alias("_source_file"))  # hidden Spark column
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("ingest_date", F.current_date()))                     # used for the folder name

sources = {
    "orders": spark.read.json(f"{LANDING}/orders.jsonl"),
    "customers": spark.read.csv(f"{LANDING}/customers.csv", header=True, inferSchema=True),
}

for name, df in sources.items():
    (with_audit(df).write
        .mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")   # replace only today's folder
        .partitionBy("ingest_date")
        .parquet(f"{BRONZE}/{name}_audited"))

orders = spark.read.parquet(f"{BRONZE}/orders_audited")
# orders.select("order_id", "_source_file", "_ingested_at", "ingest_date").show(truncate=False)
orders.select("*").show(truncate=False)
print("Rows:", orders.count())
