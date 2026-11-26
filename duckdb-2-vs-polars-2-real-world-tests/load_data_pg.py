"""Load data/sales_data.csv into public.sales_data.

load_data_pg.sql uses a server-side COPY path. Postgres runs on the
openSUSE WSL distro and cannot see this project's data/ folder, so this
script runs the same DDL and COPY options over COPY FROM STDIN.
Connection settings come from .env.
"""

from __future__ import annotations

import os
import time
from pathlib import Path

import psycopg

ROOT = Path(__file__).resolve().parent
CSV_PATH = ROOT / "data" / "sales_data.csv"
ENV_PATH = ROOT / ".env"

CREATE_TABLE = """
CREATE TABLE public.sales_data (
  order_id bigint, order_date date, customer_id bigint,
  customer_name text, product_id bigint, product_names text,
  categories text, quantity integer, price numeric, total numeric
)
"""

COPY_SQL = """
COPY public.sales_data FROM STDIN
  WITH (FORMAT csv, HEADER MATCH, ENCODING 'UTF8')
"""


def load_env(path: Path) -> None:
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value)


def main() -> None:
    load_env(ENV_PATH)
    started = time.perf_counter()
    size = CSV_PATH.stat().st_size
    print(f"Loading {CSV_PATH.name} ({size / 2**20:,.0f} MiB)", flush=True)

    with psycopg.connect("", autocommit=False) as conn:
        conn.execute("SET synchronous_commit TO off")
        with conn.cursor() as cur:
            cur.execute(
                "SELECT to_regclass('public.sales_data') IS NOT NULL"
            )
            if cur.fetchone():
                raise SystemExit(
                    "public.sales_data already exists; refusing to replace it"
                )
            cur.execute(CREATE_TABLE)
            with cur.copy(COPY_SQL) as copy:
                copied = 0
                next_report = 256 * 2**20
                with CSV_PATH.open("rb") as handle:
                    while chunk := handle.read(16 * 1024 * 1024):
                        copy.write(chunk)
                        copied += len(chunk)
                        if copied >= next_report:
                            print(
                                f"{copied / 2**20:,.0f} / {size / 2**20:,.0f} MiB",
                                flush=True,
                            )
                            next_report += 256 * 2**20
        conn.commit()
        count = conn.execute("SELECT count(*) FROM public.sales_data").fetchone()
        roles = conn.execute(
            "SELECT 1 FROM pg_roles WHERE rolname = 'pocuser'"
        ).fetchone()
        if roles:
            conn.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON public.sales_data TO pocuser")
            conn.commit()

    elapsed = time.perf_counter() - started
    print(f"Loaded {count:,} rows in {elapsed:.1f}s")


if __name__ == "__main__":
    main()
