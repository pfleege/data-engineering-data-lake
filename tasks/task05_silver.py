import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from common import *
from pyspark.sql import functions as F

spark = get_spark()

customers = (spark.read.parquet(f"{BRONZE}/customers")
            .dropDuplicates(["customer_id"])
            .withColumn("name", F.trim("name"))
            .withColumn("city", F.initcap("city"))
            .withColumn("email_domain", F.split("email", "@")[1])
            .fillna({"email": "unknown"})
            )

customers.write.mode("overwrite").parquet(f"{SILVER}/customers")

orders = (spark.read.parquet(f"{BRONZE}/orders")
          .withColumn("order_date", F.to_date("order_date"))
          )

orders.write.mode("overwrite").partitionBy("order_date").parquet(f"{SILVER}/orders")

customers.orderBy("customer_id").show()
spark.read.parquet(f"{SILVER}/orders").orderBy("order_id").show()
