#!/usr/bin/env python3
"""
Generate 100 million synthetic sales rows into:

    data/sales_data_100m.csv

Uses:
- Polars for calculation/transformation
- PyArrow for batched Arrow tables and CSV writing
- NumPy for fast synthetic random generation

No pandas is used.
"""

import time
from pathlib import Path

import numpy as np
import polars as pl
import pyarrow as pa
import pyarrow.csv as pa_csv

# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------

TOTAL_ROWS = 1_000_000

# If you get MemoryError, reduce BATCH_ROWS.
# If you have lots of RAM and want fewer batches, increase it.
BATCH_ROWS = 250_000

SEED = 42

DATA_DIR = Path("data")
OUTPUT_FILE = DATA_DIR / "sales_data.csv"

# Synthetic dimension sizes
CUSTOMER_COUNT = 1_000
PRODUCT_COUNT = 100
PRODUCT_ID_START = 200

# Date range for order_date
START_DATE = np.datetime64("2010-01-01", "D")
END_DATE = np.datetime64("2023-12-31", "D")

# Quantity and price settings
MIN_QTY = 1
MAX_QTY = 20

# Price is generated as cents from 100 to 99999 cents: $1.00 to $999.99
MIN_PRICE_CENTS = 100
MAX_PRICE_CENTS = 100_000


# ---------------------------------------------------------------------
# Arrow schemas
# ---------------------------------------------------------------------

ARROW_SCHEMA = pa.schema(
    [
        pa.field("order_id", pa.int64()),
        pa.field("order_date", pa.date32()),
        pa.field("customer_id", pa.int64()),
        pa.field("customer_name", pa.string()),
        pa.field("product_id", pa.int64()),
        pa.field("product_names", pa.string()),
        pa.field("categories", pa.string()),
        pa.field("quantity", pa.int32()),
        pa.field("price", pa.float64()),
        pa.field("total", pa.float64()),
    ]
)

# Working schema excludes total because total is calculated with Polars.
WORK_SCHEMA = pa.schema([field for field in ARROW_SCHEMA if field.name != "total"])


# ---------------------------------------------------------------------
# Synthetic dimension tables
# ---------------------------------------------------------------------

def build_dimensions(seed: int) -> dict:
    """
    Build small reusable dimension arrays for customers and products.

    customer_id is kept small, similar to your example.
    customer_name is generated as Customer_<random_number>.
    product_id starts at 200, similar to your example.
    """
    rng = np.random.default_rng(seed)

    customer_ids = np.arange(CUSTOMER_COUNT, dtype=np.int64)
    customer_name_suffixes = rng.integers(
        0,
        32_768,
        size=CUSTOMER_COUNT,
        dtype=np.int32,
    )
    customer_names = np.array(
        [f"Customer_{suffix}" for suffix in customer_name_suffixes],
        dtype=object,
    )

    product_ids = np.arange(
        PRODUCT_ID_START,
        PRODUCT_ID_START + PRODUCT_COUNT,
        dtype=np.int64,
    )
    product_names = np.array(
        [f"Product_{pid}" for pid in product_ids],
        dtype=object,
    )

    category_pool = (
        "Electronics",
        "Home & Kitchen",
        "Clothing",
        "Sports",
        "Toys",
        "Books",
        "Beauty",
        "Automotive",
        "Garden",
        "Grocery",
    )

    categories = np.array(
        [category_pool[i % len(category_pool)] for i in range(PRODUCT_COUNT)],
        dtype=object,
    )

    num_days = int((END_DATE - START_DATE) / np.timedelta64(1, "D")) + 1

    return {
        "start_date": START_DATE,
        "num_days": num_days,
        "customer_count": CUSTOMER_COUNT,
        "customer_ids": customer_ids,
        "customer_names": customer_names,
        "product_count": PRODUCT_COUNT,
        "product_ids": product_ids,
        "product_names": product_names,
        "categories": categories,
    }


# ---------------------------------------------------------------------
# Batch generator
# ---------------------------------------------------------------------

def generate_batch(
    start_order_id: int,
    rows: int,
    rng: np.random.Generator,
    dims: dict,
) -> pa.Table:
    """
    Generate one batch of synthetic sales data as a PyArrow Table.
    """

    # order_id: sequential bigint starting from 0
    order_id = np.arange(start_order_id, start_order_id + rows, dtype=np.int64)

    # order_date: random date between START_DATE and END_DATE inclusive
    day_offsets = rng.integers(
        0,
        dims["num_days"],
        size=rows,
        dtype=np.int32,
    )
    order_date = dims["start_date"] + day_offsets.astype("timedelta64[D]")

    # customer_id and customer_name
    cust_idx = rng.integers(
        0,
        dims["customer_count"],
        size=rows,
        dtype=np.int32,
    )
    customer_id = dims["customer_ids"][cust_idx]
    customer_name = dims["customer_names"][cust_idx]

    # product_id, product_names, categories
    prod_idx = rng.integers(
        0,
        dims["product_count"],
        size=rows,
        dtype=np.int32,
    )
    product_id = dims["product_ids"][prod_idx]
    product_names = dims["product_names"][prod_idx]
    categories = dims["categories"][prod_idx]

    # quantity and price
    quantity = rng.integers(
        MIN_QTY,
        MAX_QTY + 1,
        size=rows,
        dtype=np.int32,
    )

    price_cents = rng.integers(
        MIN_PRICE_CENTS,
        MAX_PRICE_CENTS,
        size=rows,
        dtype=np.int64,
    )

    price = np.round(price_cents.astype(np.float64) / 100.0, 2)

    # Convert generated NumPy arrays to Arrow arrays
    order_id_arr = pa.array(order_id, type=pa.int64())
    order_date_arr = pa.array(order_date, type=pa.date32())
    customer_id_arr = pa.array(customer_id, type=pa.int64())
    customer_name_arr = pa.array(customer_name, type=pa.string())
    product_id_arr = pa.array(product_id, type=pa.int64())
    product_names_arr = pa.array(product_names, type=pa.string())
    categories_arr = pa.array(categories, type=pa.string())
    quantity_arr = pa.array(quantity, type=pa.int32())
    price_arr = pa.array(price, type=pa.float64())

    # Use Polars to calculate total = quantity * price
    calc_table = pa.Table.from_arrays(
        [quantity_arr, price_arr],
        names=["quantity", "price"],
    )
    calc_df = pl.from_arrow(calc_table)

    total_arr = (
        calc_df.select(
            (pl.col("quantity").cast(pl.Float64) * pl.col("price"))
            .round(decimals=2)
            .alias("total")
        )
        .to_arrow()
        .column(0)
        .combine_chunks()
        .cast(pa.float64())
    )

    # Build base table without total
    table = pa.Table.from_arrays(
        [
            order_id_arr,
            order_date_arr,
            customer_id_arr,
            customer_name_arr,
            product_id_arr,
            product_names_arr,
            categories_arr,
            quantity_arr,
            price_arr,
        ],
        schema=WORK_SCHEMA,
    )

    # Append Polars-computed total column
    return table.append_column(ARROW_SCHEMA.field("total"), total_arr)


# ---------------------------------------------------------------------
# Main writer
# ---------------------------------------------------------------------

def main() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    dims = build_dimensions(SEED)
    rng = np.random.default_rng(SEED + 1)

    write_options = pa_csv.WriteOptions(
        include_header=True,
        delimiter=",",
    )

    written = 0
    batch_idx = 0
    start_time = time.perf_counter()

    # Large buffer helps for huge CSV output
    with OUTPUT_FILE.open("wb", buffering=16 * 1024 * 1024) as sink:
        writer = pa_csv.CSVWriter(
            sink,
            ARROW_SCHEMA,
            write_options=write_options,
        )

        try:
            while written < TOTAL_ROWS:
                rows = min(BATCH_ROWS, TOTAL_ROWS - written)

                table = generate_batch(
                    start_order_id=written,
                    rows=rows,
                    rng=rng,
                    dims=dims,
                )

                writer.write_table(table)

                written += rows
                batch_idx += 1

                if batch_idx % 10 == 0 or written == TOTAL_ROWS:
                    elapsed = time.perf_counter() - start_time
                    print(
                        f"{written:>13,} / {TOTAL_ROWS:,} rows | {elapsed:9.1f} s",
                        flush=True,
                    )
        finally:
            writer.close()

    print(f"Done. Wrote {OUTPUT_FILE}")


if __name__ == "__main__":
    main()
