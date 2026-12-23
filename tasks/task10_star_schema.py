"""Build a star schema in gold with 2 dimensions and 1 fact."""

import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from common import *
from pyspark.sql import functions as F

spark = get_spark()

customers = spark.read.parquet(f"{SILVER}/customers")
products = spark.read.parquet(f"{BRONZE}/products")
orders = spark.read.parquet(f"{SILVER}/orders")

# The two dimensions -> leave out email (personal data)
dim_customer = customers.select("customer_id", "name", "city", "signup_date")
dim_product = products.select("product_id", F.col("name").alias("product_name"), F.col("price").alias("list_price"))

# Create fact-table with one row per order
fct_orders = (orders
    .join(products.select("product_id", F.col("price").alias("unit_price")), "product_id", "left")
    .select("order_id", "customer_id", "product_id", "order_date", "status",
            "quantity", "unit_price",
            F.round(F.col("quantity") * F.col("unit_price"), 2).alias("line_amount")))

dim_customer.write.mode("overwrite").parquet(f"{GOLD}/dim_customer")
dim_product.write.mode("overwrite").parquet(f"{GOLD}/dim_product")
fct_orders.write.mode("overwrite").parquet(f"{GOLD}/fct_orders")

# Check the star -> run query on it
for t in ["dim_customer", "dim_product", "fct_orders"]:
    spark.read.parquet(f"{GOLD}/{t}").createOrReplaceTempView(t)

print("Fact table:")
spark.table("fct_orders").orderBy("order_id").show()

print("Revenue per product (excluding cancelled):")
spark.sql("""
    SELECT p.product_name, SUM(f.quantity) AS units, ROUND(SUM(f.line_amount), 2) AS revenue
    FROM fct_orders f
    JOIN dim_product p ON f.product_id = p.product_id
    WHERE f.status <> 'cancelled'
    GROUP BY p.product_name
    ORDER BY revenue DESC
""").show()
