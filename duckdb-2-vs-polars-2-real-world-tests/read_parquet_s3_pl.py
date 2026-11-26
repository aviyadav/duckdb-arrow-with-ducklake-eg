import os
from datetime import datetime
from time import perf_counter

import polars as pl
from dotenv import load_dotenv

load_dotenv()

source = (
    "s3://ec1-vpc-flowlogs-bucket/"
    "prod/AWSLogs/015443280042/vpcflowlogs/eu-central-1/2026/10/**/*.parquet"
)
region = "eu-central-1"
endpoint_url = "http://localhost:9000"  # RustFS S3 API; the console is on 9001.

storage_options = {
    "aws_region": region,
    "aws_endpoint_url": endpoint_url,
    "aws_allow_http": "true",
    "aws_virtual_hosted_style_request": "false",
    "aws_access_key_id": os.getenv("RUSTFS_ACCESS_KEY", "rustfsadmin"),
    "aws_secret_access_key": os.getenv("RUSTFS_SECRET_KEY", "rustfsadmin"),
}


print(f"Polars version: {pl.__version__}")
print("Polars Timing — Read Parquet Data from S3")
print("========================================")
print(f"Start time: {datetime.now():%H:%M:%S}")

start = perf_counter()

final_df = (
    pl.scan_parquet(
        source,
        storage_options=storage_options,
        parallel="auto",
    )
    .collect()
)

elapsed = perf_counter() - start

print(f"End time: {datetime.now():%H:%M:%S}")
print(f"Records read: {final_df.height:,}")
print(f"Elapsed time: {elapsed:.3f} seconds")
