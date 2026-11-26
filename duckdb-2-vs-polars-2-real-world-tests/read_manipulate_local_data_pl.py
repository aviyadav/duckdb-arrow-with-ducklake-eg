from datetime import datetime
from time import perf_counter

import polars as pl

csv_path = r"data/sales_data.csv"

print(f"Polars version: {pl.__version__}")
print("Polars Timing — Read CSV and Sum product_id")
print("==========================================")
print(f"Start time: {datetime.now():%H:%M:%S}")

start = perf_counter()

# Read all columns and rows into memory.
pdf = pl.read_csv(
    csv_path,
    try_parse_dates=True,
    schema_overrides={
        "product_id": pl.Int64,
        "price": pl.Float64,
        "total": pl.Float64,
    },
)

read_end = perf_counter()

# Sum product_id across all rows.
product_id_sum = pdf["product_id"].sum()

sum_end = perf_counter()

print(f"End time: {datetime.now():%H:%M:%S}")
print(f"Records read: {pdf.height:,}")
print(f"Sum of product_id: {product_id_sum:,}")
print(f"CSV read time: {read_end - start:.3f} seconds")
print(f"Sum time: {sum_end - read_end:.6f} seconds")
print(f"Total elapsed time: {sum_end - start:.3f} seconds")
