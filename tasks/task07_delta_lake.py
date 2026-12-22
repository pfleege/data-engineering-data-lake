"""Create a delta lake to keep track of changes over time"""

import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from common import *
from delta import configure_spark_with_delta_pip

builder = (SparkSession.builder.appName("delta-bonus").master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

path = f"{SILVER}/orders_delta"
# spark.read.parquet(f"{SILVER}/orders").write.format("delta").mode("overwrite").save(path)

# spark.sql(f"UPDATE delta.`{path}` SET status = 'shipped' WHERE order_id = 105")
# spark.sql(f"DELETE FROM delta.`{path}` WHERE order_id = 106")
# spark.read.format("delta").load(path).orderBy("order_id").show()

# spark.sql(f"DESCRIBE HISTORY delta.`{path}`").select("version", "operation").show()

# # Review history version
spark.read.format("delta").option("versionAsOf", 0).load(path).show()

# # Revert back to original
spark.sql(f"RESTORE TABLE delta.`{path}` TO VERSION AS OF 0")
spark.read.format("delta").load(path).orderBy("order_id").show()
spark.sql(f"DESCRIBE HISTORY delta.`{path}`").select("version", "timestamp", "operation").show(truncate=False)
