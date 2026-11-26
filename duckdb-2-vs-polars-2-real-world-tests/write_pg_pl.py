import os
from datetime import datetime
from time import perf_counter
from urllib.parse import quote

import polars as pl
from dotenv import load_dotenv

# password = getpass("PostgreSQL password: ")

load_dotenv()

db_user = os.getenv("PGUSER")
db_password = os.getenv("PGPASSWORD", "")
db_host = os.getenv("PGHOST", "127.0.0.1")
db_port = os.getenv("PGPORT", "5432")
db_name = os.getenv("PGDATABASE", "pocdb")

if not db_user:
    raise SystemExit("PGUSER is not set. Check .env or export it.")

connection_uri = (
    f"postgresql://{quote(db_user, safe='')}:{quote(db_password, safe='')}"
    f"@{db_host}:{db_port}/{quote(db_name, safe='')}"
)

# Load the source data separately from the database-write timing.
csv_start = perf_counter()

pdf = pl.read_csv(
    r"data/sales_data.csv",
    n_rows=1_000_000,
    try_parse_dates=True,
    schema_overrides={
        "price": pl.Float64,
        "total": pl.Float64,
    },
)

print(f"CSV records loaded: {pdf.height:,}")
print(f"CSV read time: {perf_counter() - csv_start:.3f} seconds")

print(f"\nPolars version: {pl.__version__}")
print("Polars Timing — Write PostgreSQL Table")
print("=====================================")
print(f"Start time: {datetime.now():%H:%M:%S}")

start = perf_counter()

pdf.write_database(
    table_name="public.polars_test",
    connection=connection_uri,
    engine="adbc",
    if_table_exists="fail",
)

elapsed = perf_counter() - start

print(f"End time: {datetime.now():%H:%M:%S}")
print(f"Elapsed time: {elapsed:.3f} seconds")
print(f"Write rate: {pdf.height / elapsed:,.0f} rows/second")

# Verify the committed row count, outside the write timing.
verification = pl.read_database_uri(
    query="SELECT COUNT(*) AS row_count FROM public.polars_test",
    uri=connection_uri,
    engine="adbc",
)

print(f"Records verified in PostgreSQL: {verification.item():,}")
