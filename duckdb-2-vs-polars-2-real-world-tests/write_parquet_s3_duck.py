import os
from datetime import datetime
from time import perf_counter

import duckdb as db
from dotenv import load_dotenv

load_dotenv()

source = "data/sales_data.csv"
destination = (
    "s3://my-bucket/duckdb/sales_data.parquet"
)
region = "eu-central-1"
endpoint = "localhost:9000"  # RustFS S3 API; the console is on 9001.
access_key = os.getenv("RUSTFS_ACCESS_KEY", "rustfsadmin")
secret_key = os.getenv("RUSTFS_SECRET_KEY", "rustfsadmin")

# Prepare DuckDB outside the timed section.
con = db.connect(database=":memory:")
con.execute("INSTALL httpfs")
con.execute("LOAD httpfs")
con.execute("INSTALL aws")
con.execute("LOAD aws")

print(f"DuckDB version: {db.__version__}")
print("DuckDB Timing — CSV to Parquet on S3")
print("===================================")
print(f"Destination: {destination}")
print(f"Start time: {datetime.now():%H:%M:%S}")

start = perf_counter()

region_sql = region.replace("'", "''")
endpoint_sql = endpoint.replace("'", "''")
key_sql = access_key.replace("'", "''")
secret_sql = secret_key.replace("'", "''")
source_sql = source.replace("'", "''")
destination_sql = destination.replace("'", "''")

con.execute(f"""
    CREATE OR REPLACE SECRET s3_credentials (
        TYPE s3,
        PROVIDER config,
        KEY_ID '{key_sql}',
        SECRET '{secret_sql}',
        REGION '{region_sql}',
        ENDPOINT '{endpoint_sql}',
        USE_SSL false,
        URL_STYLE 'path'
    )
""")

# Read, compress and upload without first creating a full local table.
con.execute(f"""
    COPY (
        SELECT *
        FROM read_csv(
            '{source_sql}',
            header = true,
            types = {{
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
            }}
        )
    )
    TO '{destination_sql}'
    (
        FORMAT PARQUET,
        COMPRESSION ZSTD,
        COMPRESSION_LEVEL 3,
        ROW_GROUP_SIZE 100000
    )
""")

elapsed = perf_counter() - start

print(f"End time: {datetime.now():%H:%M:%S}")
print(f"Total elapsed time: {elapsed:.3f} seconds")
print(f"Total elapsed time: {elapsed / 60:.2f} minutes")

# Verify the output row count outside the timed section.
row = con.execute(f"""
    SELECT COUNT(*)
    FROM read_parquet('{destination_sql}')
""").fetchone()
if row is None:
    raise RuntimeError("COUNT(*) returned no row")
records_written = row[0]

print(f"Records verified on S3: {records_written:,}")

con.close()
