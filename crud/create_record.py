import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from common import *
from datetime import date

spark = get_spark()

# Add record to orders
columns = "order_id long, customer_id long, product_id string, quantity long, status string, order_date date"
new_orders = spark.createDataFrame([
    (107, 2, "P3", 1, "pending", date(2026, 12, 10)),
    (108, 5, "P2", 4, "pending", date(2026, 12, 10)),
], columns)

new_orders.write.mode("append").partitionBy("order_date").parquet(f"{SILVER}/orders")

spark.read.parquet(f"{SILVER}/orders").orderBy("order_id").show()