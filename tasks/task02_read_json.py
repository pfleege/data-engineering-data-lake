import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from common import *

spark = get_spark()

# Test reading JSON Lines
orders = spark.read.json(f"{LANDING}/orders.jsonl")
orders.show()

# Test reading normal JSON + check types in schema
products = spark.read.json(f"{LANDING}/products.json", multiLine=True)
products.show()
products.printSchema()