import pandas as pd

orders_pre = pd.read_parquet("lake/bronze/orders")
print(orders_pre)

orders = pd.read_parquet("lake/silver/orders")
print(orders)