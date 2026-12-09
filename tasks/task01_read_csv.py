import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from common import *

spark = get_spark()

# Unclean data -> try to have Python guess the types (inferSchema)
customers = spark.read.csv(f"{LANDING}/customers.csv", header=True, inferSchema=True)
customers.show()
customers.printSchema()
print("Rows:", customers.count())