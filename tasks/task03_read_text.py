import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from common import *
from pyspark.sql import functions as F

spark = get_spark()

raw = spark.read.text(f"{LANDING}/app.log")
raw.show(truncate=False)
# Result (row 1): "2026-12-01 08:15:02 INFO user=1 action=login"

# Use regular expression to split up the result
pattern = r"^(\S+ \S+) (\w+) user=(\d+) action=(\w+)$"

logs = raw.select(
    F.to_timestamp(F.regexp_extract("value", pattern, 1)).alias("event_time"),
    (F.regexp_extract("value", pattern, 2)).alias("level"),
    (F.regexp_extract("value", pattern, 3)).cast("int").alias("customer_id"),
    (F.regexp_extract("value", pattern, 4)).alias("action")
)
logs.show()

# Display all error logs
logs.filter(F.col("level") == "ERROR").show()