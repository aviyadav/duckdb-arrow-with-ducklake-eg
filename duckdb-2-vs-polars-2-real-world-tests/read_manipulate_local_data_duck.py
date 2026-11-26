from datetime import datetime
from time import perf_counter

import duckdb as db

con = db.connect(database=":memory:")

print(f"DuckDB version: {db.__version__}")
print("DuckDB Timing — Read CSV and Sum product_id")
print("==========================================")
print(f"Start time: {datetime.now():%H:%M:%S}")

start = perf_counter()

# Fully load all columns and rows into an in-memory DuckDB table.
con.execute("""
    CREATE TABLE sales_data AS
    SELECT *
    FROM read_csv(
        'data/sales_data.csv',
        header = true,
        types = {
            'order_id': 'BIGINT',
            'order_date': 'DATE',
            'customer_id': 'BIGINT',
            'customer_name': 'VARCHAR',
            'product_id': 'BIGINT',
            'product_names': 'VARCHAR',
            'categories': 'VARCHAR',
            'quantity': 'BIGINT',
            'price': 'DOUBLE',
            'total': 'DOUBLE'
        }
    )
""")

read_end = perf_counter()

product_id_sum = con.execute("""
    SELECT SUM(product_id)
    FROM sales_data
""").fetchone()

sum_end = perf_counter()

# Count outside the timed section.
row_count = con.execute(
    "SELECT COUNT(*) FROM sales_data"
).fetchone()

print(f"End time: {datetime.now():%H:%M:%S}")
print(f"Records read: {row_count:,}")
print(f"Sum of product_id: {product_id_sum:,}")
print(f"CSV read time: {read_end - start:.3f} seconds")
print(f"Sum time: {sum_end - read_end:.6f} seconds")
print(f"Total elapsed time: {sum_end - start:.3f} seconds")

# Keep con open if you want to run further queries on sales_data.
con.close()
