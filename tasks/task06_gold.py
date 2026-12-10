import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from common import *

spark = get_spark()

for name in ["orders", "customers"]:
    spark.read.parquet(f"{SILVER}/{name}").createOrReplaceTempView(name)

spark.read.parquet(f"{BRONZE}/products").createOrReplaceTempView("products")

revenue = spark.sql("""
    SELECT
        c.city,
        COUNT(*) AS orders,
        ROUND(SUM(o.quantity * p.price), 2) AS revenue
    FROM
        orders o JOIN
        customers c ON
        o.customer_id = c.customer_id JOIN
        products p ON
        o.product_id = p.product_id
    WHERE
        o.status <> 'cancelled'
    GROUP BY
        c.city
    ORDER BY
        revenue DESC
""")

revenue.show()
revenue.write.mode("overwrite").parquet(f"{GOLD}/revenue_by_city")