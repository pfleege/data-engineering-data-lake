import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from common import *

spark = get_spark()

sources = {
    "customers": spark.read.csv(f"{LANDING}/customers.csv", header=True, inferSchema=True),
    "orders": spark.read.json(f"{LANDING}/orders.jsonl"),
    "products": spark.read.json(f"{LANDING}/products.json", multiLine=True),
    "logs": spark.read.text(f"{LANDING}/app.log"),
}

for name, df in sources.items():
    df.write.mode("overwrite").parquet(f"{BRONZE}/{name}")
    print(name, "->", spark.read.parquet(f"{BRONZE}/{name}").count(), "rows")