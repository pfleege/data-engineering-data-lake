import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from common import *
from pyspark.sql import functions as F

spark = get_spark()

path = f"{SILVER}/orders"
orders = spark.read.parquet(path)

# Modify order status
day = orders.filter(F.column("order_date") == "2026-12-02")
modified = day.withColumn("status", F.when(F.col("order_id") == 103, "shipped").otherwise(F.col("status")))

# Staging used in the first step
modified.write.mode("overwrite").parquet(f"{STAGING}/orders")

# Pick value from staging and replace in silver (path)
(spark.read.parquet(f"{STAGING}/orders")
    .write.mode("overwrite")
    .option("partitionOverwriteMode", "dynamic")   # Replace only partitions present in new data
    .partitionBy("order_date")
    .parquet(path)
 )

spark.read.parquet(path).orderBy("order_id").show()