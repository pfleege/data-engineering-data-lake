"""Validate a new batch -> send 'bad rows' to quarantine."""

import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from common import *
from pyspark.sql import functions as F

spark = get_spark()

batch = spark.read.json(f"{LANDING}/orders_batch2.jsonl")
products = spark.read.parquet(f"{BRONZE}/products").select("product_id", F.col("name").alias("product_name"))

# Left join -> orders with an unknown product get NULL in product_name
checked = batch.join(products, "product_id", "left")

# One rule per entry + give name to violation
rules = F.array(
    F.when(F.col("customer_id").isNull(), "missing_customer"),
    F.when(F.col("product_name").isNull(), "unknown_product"),
    F.when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "bad_quantity"),
    F.when(F.col("status").isNull() | ~F.col("status").isin("pending", "shipped", "cancelled"), "bad_status"),
)
checked = checked.withColumn("_reject_reasons", F.filter(rules, lambda r: r.isNotNull()))

good = checked.filter(F.size("_reject_reasons") == 0).drop("_reject_reasons", "product_name")
bad = (checked.filter(F.size("_reject_reasons") > 0)
    .withColumn("_reject_reasons", F.concat_ws(",", "_reject_reasons"))
    .drop("product_name")
    .withColumn("_rejected_at", F.current_timestamp()))

good.write.mode("overwrite").parquet(f"{SILVER}/orders_batch2")
bad.write.mode("overwrite").parquet(f"{QUARANTINE}/orders_batch2")

print("GOOD rows (silver/orders_batch2):")
spark.read.parquet(f"{SILVER}/orders_batch2").orderBy("order_id").show()
print("QUARANTINED rows (quarantine/orders_batch2):")
spark.read.parquet(f"{QUARANTINE}/orders_batch2").orderBy("order_id") \
    .select("order_id", "customer_id", "product_id", "quantity", "status", "_reject_reasons").show(truncate=False)
print(f"{good.count()} good, {bad.count()} quarantined, {batch.count()} received")
