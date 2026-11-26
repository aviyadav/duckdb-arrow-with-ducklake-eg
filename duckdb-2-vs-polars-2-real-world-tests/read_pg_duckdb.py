import os
from datetime import datetime
from time import perf_counter
from urllib.parse import quote

import duckdb as db
from dotenv import load_dotenv

load_dotenv()

db_user = os.getenv("PGUSER")
db_password = os.getenv("PGPASSWORD", "")
db_host = os.getenv("PGHOST", "127.0.0.1")
db_port = os.getenv("PGPORT", "5432")
db_name = os.getenv("PGDATABASE", "pocdb")

connection_uri = (
    f"postgresql://{quote(db_user, safe='')}:{quote(db_password, safe='')}"
    f"@{db_host}:{db_port}/{quote(db_name, safe='')}"
)

# Prepare DuckDB outside the timed section.
con = db.connect(database=":memory:")
con.execute("INSTALL postgres")
con.execute("LOAD postgres")

print(f"DuckDB version: {db.__version__}")
print("DuckDB Timing — Read PostgreSQL Table")
print("====================================")
print(f"Start time: {datetime.now():%H:%M:%S}")

start = perf_counter()

# Attach your PostgreSQL database without allowing writes.
uri_sql = connection_uri.replace("'", "''")
con.execute(
    f"ATTACH '{uri_sql}' AS pg (TYPE postgres, READ_ONLY)"
)

# Execute the query and fully materialise the result.
pdf = con.sql("""
    SELECT *
    FROM pg.public.sales_data
""").pl()

elapsed = perf_counter() - start

print(f"End time: {datetime.now():%H:%M:%S}")
print(f"Records read: {pdf.height:,}")
print(f"Elapsed time: {elapsed:.3f} seconds")

con.close()
