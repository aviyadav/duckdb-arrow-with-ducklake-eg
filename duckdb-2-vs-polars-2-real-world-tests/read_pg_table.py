import os
from datetime import datetime
from time import perf_counter

# from getpass import getpass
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

query = "SELECT * FROM public.sales_data"

print(f"Polars version: {pl.__version__}")
print("Polars Timing — Read PostgreSQL Table")
print("====================================")
print(f"Start time: {datetime.now():%H:%M:%S}")

start = perf_counter()

pdf = pl.read_database_uri(
    query=query,
    uri=connection_uri,
    engine="adbc",
)

elapsed = perf_counter() - start

print(f"End time: {datetime.now():%H:%M:%S}")
print(f"Records read: {pdf.height:,}")
print(f"Elapsed time: {elapsed:.3f} seconds")
