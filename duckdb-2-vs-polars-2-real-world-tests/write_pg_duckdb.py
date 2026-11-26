import os
from datetime import datetime
from time import perf_counter

# from getpass import getpass
from urllib.parse import quote

import duckdb as db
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

con = db.connect(database=":memory:")
con.execute("INSTALL postgres")
con.execute("LOAD postgres")

# Fully load the CSV before starting the database-write timer.
csv_start = perf_counter()

con.execute("""
    CREATE TABLE source_data AS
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
    LIMIT 1000000
""")

csv_elapsed = perf_counter() - csv_start

row = con.execute("SELECT COUNT(*) FROM source_data").fetchone()
if row is None:
    raise RuntimeError("COUNT(*) returned no row")
row_count = row[0]

print(f"CSV records loaded: {row_count:,}")
print(f"CSV load time: {csv_elapsed:.3f} seconds")

print(f"\nDuckDB version: {db.__version__}")
print("DuckDB Timing — Write PostgreSQL Table")
print("=====================================")
print(f"Start time: {datetime.now():%H:%M:%S}")

start = perf_counter()

uri_sql = connection_uri.replace("'", "''")
con.execute(f"ATTACH '{uri_sql}' AS pg (TYPE postgres)")

# Creates the PostgreSQL table and writes all source rows.
# Fails if the destination table already exists.
con.execute("""
    CREATE TABLE pg.public.duckdb_test AS
    SELECT * FROM source_data
""")

elapsed = perf_counter() - start

print(f"End time: {datetime.now():%H:%M:%S}")
print(f"Elapsed time: {elapsed:.3f} seconds")
print(f"Write rate: {row_count / elapsed:,.0f} rows/second")

# Verify the committed row count outside the write timing.
verified_row = con.execute("""
    SELECT *
    FROM postgres_query(
        'pg',
        'SELECT COUNT(*) FROM public.duckdb_test'
    )
""").fetchone()
if verified_row is None:
    raise RuntimeError("PostgreSQL COUNT(*) returned no row")
verified_count = verified_row[0]

print(f"Records verified in PostgreSQL: {verified_count:,}")

con.close()
