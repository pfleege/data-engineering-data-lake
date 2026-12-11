import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from common import *
from pyspark.sql import functions as F
import shutil

spark = get_spark()
path = f"{SILVER}/orders"

# # Safely delete record via staging:

# # 1. Select data
# keep = (spark.read.parquet(path)
#         .filter(F.col("order_date") == "2026-12-02")
#         .filter(F.col("order_id") != 104)
#         )
# # 2. Save selected data in staging
# keep.write.mode("overwrite").parquet(f"{STAGING}/orders")
# # 3. Update record in silver
# (spark.read.parquet(f"{STAGING}/orders")
#         .write.mode("overwrite")
#         .option("partitionOverwriteMode", "dynamic")
#         .partitionBy("order_date")
#         .parquet(path)
#         )

# Delete entire folder
shutil.rmtree(f"{path}/order_date=2026-12-01")

spark.read.parquet(path).orderBy("order_id").show()