import os
from datetime import datetime
from time import perf_counter

import polars as pl
from dotenv import load_dotenv

load_dotenv()

source = r"data/sales_data.csv"
destination = (
    "s3://my-bucket/polars/sales_data.parquet"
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
print("Polars Timing — CSV to Parquet on S3")
print("===================================")
print(f"Destination: {destination}")
print(f"Start time: {datetime.now():%H:%M:%S}")

start = perf_counter()

sales = pl.scan_csv(
    source,
    schema_overrides={
        "order_id": pl.Int64,
        "order_date": pl.Date,
        "customer_id": pl.Int64,
        "customer_name": pl.String,
        "product_id": pl.Int64,
        "product_names": pl.String,
        "categories": pl.String,
        "quantity": pl.Int64,
        "price": pl.Float64,
        "total": pl.Float64,
    },
)

sales.sink_parquet(
    destination,
    compression="zstd",
    compression_level=3,
    row_group_size=100_000,
    storage_options=storage_options,
    engine="streaming",
)

elapsed = perf_counter() - start

print(f"End time: {datetime.now():%H:%M:%S}")
print(f"Total elapsed time: {elapsed:.3f} seconds")
print(f"Total elapsed time: {elapsed / 60:.2f} minutes")

# Verify the output row count outside the timed section.
# Parquet metadata allows counting without loading every column.
records_written = (
    pl.scan_parquet(
        destination,
        storage_options=storage_options,
    )
    .select(pl.len())
    .collect()
    .item()
)

print(f"Records verified on S3: {records_written:,}")
