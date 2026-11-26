"""Generate a synthetic sales CSV for the Postgres / DuckDB / Polars tests.

Columns:
order_id, order_date, customer_id, customer_name, product_id,
product_names, categories, quantity, price, total.

Random values are produced with pyarrow.compute (no pandas, no numpy).
Polars derives price/total as decimals and writes the CSV.
Rows are streamed in chunks so 100 million rows do not all sit in memory.
"""

from __future__ import annotations

import datetime as dt
import time
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc

N_ROWS = 1_000_000
CHUNK_ROWS = 500_000
SEED = 2026

DATE_START = dt.date(2010, 1, 1)
DATE_END = dt.date(2023, 12, 31)
CUSTOMER_ID_MAX = 1000  # 0 .. 999
NAME_SUFFIX_MAX = 40_000  # Customer_0 .. Customer_39999
PRODUCT_ID_START = 201

# product_id 201 .. 211. Price is stored in cents so money stays exact.
PRODUCTS: tuple[tuple[str, str, int], ...] = (
    ("Wireless Mouse", "Electronics", 2499),
    ("Mechanical Keyboard", "Electronics", 8999),
    ("USB-C Hub", "Electronics", 3499),
    ("Desk Lamp", "Home", 1999),
    ("Notebook Pack", "Office", 1299),
    ("Ballpoint Pens", "Office", 499),
    ("Coffee Mug", "Home", 999),
    ("Water Bottle", "Sports", 1599),
    ("Yoga Mat", "Sports", 2999),
    ("Running Socks", "Apparel", 799),
    ("Cotton T-Shirt", "Apparel", 1899),
)
PRODUCT_ID_COUNT = len(PRODUCTS)
QUANTITY_MAX = 20  # 1 .. 20

OUTPUT_PATH = Path(__file__).resolve().parent / "data" / "sales_data.csv"

PRICE = pl.Decimal(precision=12, scale=2)
TOTAL = pl.Decimal(precision=14, scale=2)


def _rand_int(n: int, upper: int, seed: int) -> pa.Array:
    """Uniform integers in [0, upper)."""
    draws = pc.random(n, initializer=seed)
    scaled = pc.multiply(draws, upper)
    return pc.cast(pc.floor(scaled), pa.int32())


def _chunk_seed(chunk_index: int, column: int) -> int:
    return SEED + chunk_index * 10 + column


def build_sales_chunk(start: int, n_rows: int, chunk_index: int) -> pl.DataFrame:
    n_days = (DATE_END - DATE_START).days + 1
    epoch_offset = (DATE_START - dt.date(1970, 1, 1)).days

    product_offset = _rand_int(n_rows, PRODUCT_ID_COUNT, seed=_chunk_seed(chunk_index, 3))
    product_ids = pc.add(product_offset, pa.scalar(PRODUCT_ID_START, type=pa.int32()))

    names = pa.array([item[0] for item in PRODUCTS])
    categories = pa.array([item[1] for item in PRODUCTS])
    prices_cents = pa.array([item[2] for item in PRODUCTS], type=pa.int32())

    day_offsets = _rand_int(n_rows, n_days, seed=_chunk_seed(chunk_index, 0))
    order_dates = pc.add(day_offsets, pa.scalar(epoch_offset, type=pa.int32())).cast(
        pa.date32()
    )
    name_suffixes = _rand_int(n_rows, NAME_SUFFIX_MAX, seed=_chunk_seed(chunk_index, 2))
    customer_names = pc.binary_join_element_wise(
        pa.scalar("Customer_"),
        pc.cast(name_suffixes, pa.string()),
        "",
    )
    quantity = pc.add(
        _rand_int(n_rows, QUANTITY_MAX, seed=_chunk_seed(chunk_index, 4)),
        pa.scalar(1, type=pa.int32()),
    )

    frame = pl.DataFrame(
        {
            "order_id": pl.int_range(start, start + n_rows, eager=True, dtype=pl.Int64),
            "order_date": pl.from_arrow(order_dates),
            "customer_id": pl.from_arrow(
                _rand_int(n_rows, CUSTOMER_ID_MAX, seed=_chunk_seed(chunk_index, 1))
            ).cast(pl.Int64),
            "customer_name": pl.from_arrow(customer_names),
            "product_id": pl.from_arrow(product_ids).cast(pl.Int64),
            "product_names": pl.from_arrow(pc.take(names, product_offset)),
            "categories": pl.from_arrow(pc.take(categories, product_offset)),
            "quantity": pl.from_arrow(quantity),
            "price_cents": pl.from_arrow(pc.take(prices_cents, product_offset)),
        }
    )
    hundred = pl.lit(100).cast(pl.Decimal(8, 2))
    return frame.with_columns(
        (pl.col("price_cents").cast(pl.Decimal(12, 2)) / hundred)
        .cast(PRICE)
        .alias("price"),
    ).with_columns(
        (pl.col("price") * pl.col("quantity")).cast(TOTAL).alias("total"),
    ).drop("price_cents")


def write_sales_csv(path: Path, n_rows: int = N_ROWS, chunk_rows: int = CHUNK_ROWS) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    written = 0
    chunk_index = 0
    with tmp_path.open("w", encoding="utf-8", newline="") as handle:
        while written < n_rows:
            size = min(chunk_rows, n_rows - written)
            chunk = build_sales_chunk(written, size, chunk_index)
            chunk.write_csv(handle, include_header=written == 0)
            written += size
            chunk_index += 1
            print(f"  {written:,} / {n_rows:,}", flush=True)
    tmp_path.replace(path)
    return written


def main() -> None:
    started = time.perf_counter()
    written = write_sales_csv(OUTPUT_PATH)
    elapsed = time.perf_counter() - started
    size_mb = OUTPUT_PATH.stat().st_size / (1024 * 1024)
    print(f"Wrote {written:,} rows to {OUTPUT_PATH}")
    print(f"{size_mb:.1f} MiB in {elapsed:.1f}s")


if __name__ == "__main__":
    main()
