import pandas as pd

customers = pd.read_parquet("lake/bronze/customers")
print(customers)

orders = pd.read_parquet("lake/silver/customers")
print(orders)