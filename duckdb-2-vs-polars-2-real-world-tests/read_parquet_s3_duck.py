import os
from datetime import datetime
from time import perf_counter

import duckdb as db
from dotenv import load_dotenv

load_dotenv()

source = (
    "s3://ec1-vpc-flowlogs-bucket/"
    "prod/AWSLogs/015443280042/vpcflowlogs/eu-central-1/2026/10/**/*.parquet"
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
print("DuckDB Timing — Read Parquet Data from S3")
print("========================================")
print(f"Start time: {datetime.now():%H:%M:%S}")

start = perf_counter()

region_sql = region.replace("'", "''")
endpoint_sql = endpoint.replace("'", "''")
key_sql = access_key.replace("'", "''")
secret_sql = secret_key.replace("'", "''")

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

# Read all matching files and fully materialise the result.
final_df = con.read_parquet(source).pl()

elapsed = perf_counter() - start

print(f"End time: {datetime.now():%H:%M:%S}")
print(f"Records read: {final_df.height:,}")
print(f"Elapsed time: {elapsed:.3f} seconds")

con.close()
