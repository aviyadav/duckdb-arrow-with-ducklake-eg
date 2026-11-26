#!/usr/bin/env python3
"""Generate synthetic sales data (default: 1,000,000 rows) -> data/sales_data_1m.csv.

polars  : columnar batch generation
pyarrow : streaming CSV writer (constant memory, one batch at a time)
numpy   : fast random number generation only

Column / type mapping (CSV itself is untyped):
    order_id      bigint  -> int64    (sequential, starts at 0)
    order_date    date    -> date32   (written as YYYY-MM-DD)
    customer_id   bigint  -> int64    (1 .. 1000)
    customer_name text    -> string   (Customer_0 .. Customer_49999)
    product_id    bigint  -> int64    (201 .. 220)
    product_names text    -> string   (Product_<id>)
    categories    text    -> string   (product's category)
    quantity      integer -> int32    (1 .. 10)
    price         numeric -> float64  (per-product unit price, 2 decimals)
    total         numeric -> float64  (round(quantity * price, 2))
"""

from __future__ import annotations

import argparse
import time
from datetime import date
from pathlib import Path

import numpy as np
import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv

# ------------------------------- settings -----------------------------------

N_PRODUCTS        = 20
PRODUCT_ID_BASE   = 201
CUSTOMER_ID_MAX   = 1_000
CUSTOMER_NAME_MAX = 50_000
QTY_MIN, QTY_MAX  = 1, 10
DATE_START        = date(2010, 1, 1)
DATE_END          = date(2025, 12, 31)
CATEGORIES        = ["Electronics", "Clothing", "Home & Kitchen", "Sports", "Books", "Toys"]
EPOCH             = date(1970, 1, 1)

ARROW_SCHEMA = pa.schema([
    ("order_id",      pa.int64()),
    ("order_date",    pa.date32()),
    ("customer_id",   pa.int64()),
    ("customer_name", pa.string()),
    ("product_id",    pa.int64()),
    ("product_names", pa.string()),
    ("categories",    pa.string()),
    ("quantity",      pa.int32()),
    ("price",         pa.float64()),
    ("total",         pa.float64()),
])
COLUMNS = ARROW_SCHEMA.names


def build_catalog(seed: int) -> dict[str, pa.Array]:
    """Small fixed product dimension table, kept as Arrow arrays for fast take()."""
    rng = np.random.default_rng(seed)
    ids = np.arange(PRODUCT_ID_BASE, PRODUCT_ID_BASE + N_PRODUCTS, dtype=np.int64)
    prices = np.round(rng.uniform(5.0, 1000.0, N_PRODUCTS), 2)
    return {
        "ids":        pa.array(ids),
        "names":      pa.array([f"Product_{i}" for i in ids]),
        "categories": pa.array([CATEGORIES[i % len(CATEGORIES)] for i in range(N_PRODUCTS)]),
        "prices":     pa.array(prices),
    }


def make_batch(start: int, n: int, rng: np.random.Generator,
               catalog: dict[str, pa.Array], day_min: int, day_max: int) -> pl.DataFrame:
    """Generate one batch of n rows entirely with vectorized operations."""
    pidx = rng.integers(0, N_PRODUCTS, size=n, dtype=np.int32)
    return (
        pl.DataFrame({
            "order_id":      np.arange(start, start + n, dtype=np.int64),
            "order_date":    pl.Series(
                                 rng.integers(day_min, day_max + 1, size=n, dtype=np.int32)
                             ).cast(pl.Date),                      # int32 days -> Date
            "customer_id":   rng.integers(1, CUSTOMER_ID_MAX + 1, size=n, dtype=np.int64),
            "_suffix":       rng.integers(0, CUSTOMER_NAME_MAX, size=n, dtype=np.int32),
            "product_id":    pl.Series(pc.take(catalog["ids"], pidx)),
            "product_names": pl.Series(pc.take(catalog["names"], pidx)),
            "categories":    pl.Series(pc.take(catalog["categories"], pidx)),
            "quantity":      rng.integers(QTY_MIN, QTY_MAX + 1, size=n, dtype=np.int32),
            "price":         pl.Series(pc.take(catalog["prices"], pidx)),
        })
        .with_columns(
            customer_name=pl.concat_str(pl.lit("Customer_"), pl.col("_suffix").cast(pl.String)),
            total=(pl.col("quantity") * pl.col("price")).round(2),
        )
        .select(COLUMNS)
    )


def hms(seconds: float) -> str:
    h, rem = divmod(int(seconds), 3600)
    m, s = divmod(rem, 60)
    return f"{h}:{m:02d}:{s:02d}"


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Generate synthetic sales CSV with polars + pyarrow.")
    p.add_argument("--rows",       type=int,  default=1_000_000,   help="total rows (default 1M)")
    p.add_argument("--batch-size", type=int,  default=2_000_000,   help="rows per batch (memory knob)")
    p.add_argument("--seed",       type=int,  default=42,          help="RNG seed for reproducibility")
    p.add_argument("--out",        type=Path, default=Path("data/sales_data.csv"))
    args = p.parse_args()
    if args.rows <= 0 or args.batch_size <= 0:
        p.error("--rows and --batch-size must be positive")
    return args


def main() -> None:
    args = parse_args()
    out_path: Path = args.out
    out_path.parent.mkdir(parents=True, exist_ok=True)   # creates data/ if missing

    rng     = np.random.default_rng(args.seed)
    catalog = build_catalog(args.seed)
    day_min = (DATE_START - EPOCH).days
    day_max = (DATE_END   - EPOCH).days

    print(f"Writing {args.rows:,} rows -> {out_path} "
          f"(batch={args.batch_size:,}, seed={args.seed})", flush=True)

    t0, written = time.perf_counter(), 0
    with open(out_path, "wb") as sink:
        writer = pacsv.CSVWriter(
            sink, ARROW_SCHEMA,
            write_options=pacsv.WriteOptions(include_header=True),
        )
        try:
            while written < args.rows:
                n = min(args.batch_size, args.rows - written)
                batch = make_batch(written, n, rng, catalog, day_min, day_max)
                # polars -> arrow (cast guarantees an exact schema match), then stream out
                writer.write(batch.to_arrow().cast(ARROW_SCHEMA))
                written += n

                elapsed = time.perf_counter() - t0
                rate = written / elapsed
                eta = (args.rows - written) / rate if rate else 0.0
                print(f"  {written:>13,}/{args.rows:,} ({written / args.rows:6.1%}) | "
                      f"{rate:,.0f} rows/s | elapsed {hms(elapsed)} | ETA {hms(eta)}",
                      flush=True)
        finally:
            writer.close()   # flush remaining buffer

    size_gib = out_path.stat().st_size / 1024**3
    print(f"Done: {written:,} rows, {size_gib:.2f} GiB, "
          f"total time {hms(time.perf_counter() - t0)}", flush=True)


if __name__ == "__main__":
    main()
