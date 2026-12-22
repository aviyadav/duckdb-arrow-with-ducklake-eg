#!/usr/bin/env python3
"""Generate synthetic AWS VPC flow logs as partitioned Parquet files.

The output layout matches what ``bench_verification.py`` reads::

    <output-dir>/year=YYYY/month=MM/part-NNNNNN.parquet

Rows are generated in batches by worker processes and written directly to
disk, so memory usage is bounded by roughly ``workers * batch_size`` rows
regardless of the total row count (up to 1.5 billion rows).
"""

from __future__ import annotations

import argparse
import multiprocessing as mp
import os
import shutil
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

# One native thread per worker process; parallelism comes from the process pool.
os.environ.setdefault("POLARS_MAX_THREADS", "1")

import numpy as np
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

MAX_ROWS = 1_500_000_000
DEFAULT_ROWS = 1_000_000
DEFAULT_OUTPUT_DIR = "data/base_flowlogs_partitioned"
DEFAULT_BATCH_SIZE = 500_000
DEFAULT_ROW_GROUP_SIZE = 250_000

ACCOUNT_IDS = np.array(["111122223333", "444455556666", "777788889999"])
NUM_ENIS = 512
COMMON_DST_PORTS = np.array([443, 80, 22, 53, 3306, 8080, 8443, 123, 25, 3389], dtype=np.int32)
COMMON_DST_PROBS = np.array(
    [0.38, 0.24, 0.10, 0.08, 0.05, 0.05, 0.04, 0.03, 0.02, 0.01], dtype=np.float64
)


@dataclass(frozen=True)
class Task:
    task_id: int
    year: int
    month: int
    n_rows: int
    month_start_epoch: int
    month_seconds: int
    seed: int


def _build_eni_ids() -> np.ndarray:
    rng = np.random.default_rng(20240101)
    values = rng.integers(0, 2**63, size=NUM_ENIS, dtype=np.int64)
    return np.array([f"eni-{v:017x}" for v in values])


ENI_IDS = _build_eni_ids()

# Worker-local settings populated by the pool initializer.
_OUT_DIR = Path(DEFAULT_OUTPUT_DIR)
_COMPRESSION = "zstd"
_ROW_GROUP_SIZE = DEFAULT_ROW_GROUP_SIZE


def _init_worker(out_dir: str, compression: str, row_group_size: int) -> None:
    global _OUT_DIR, _COMPRESSION, _ROW_GROUP_SIZE
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    _OUT_DIR = Path(out_dir)
    _COMPRESSION = compression
    _ROW_GROUP_SIZE = row_group_size


def _gen_ip_octets(rng: np.random.Generator, n: int) -> tuple[np.ndarray, ...]:
    """Generate realistic RFC1918 IPv4 octets as four int arrays."""
    first = rng.choice(
        np.array([10, 172, 192], dtype=np.int32), size=n, p=[0.6, 0.25, 0.15]
    )
    second = np.where(
        first == 10,
        rng.integers(0, 8, size=n, dtype=np.int32),
        np.where(
            first == 172,
            rng.integers(16, 32, size=n, dtype=np.int32),
            rng.integers(0, 4, size=n, dtype=np.int32),
        ),
    )
    third = rng.integers(0, 256, size=n, dtype=np.int32)
    fourth = rng.integers(1, 255, size=n, dtype=np.int32)
    return first, second, third, fourth


def _generate_and_write(task: Task) -> tuple[int, int, str]:
    rng = np.random.default_rng(task.seed)
    n = task.n_rows

    src = _gen_ip_octets(rng, n)
    dst = _gen_ip_octets(rng, n)

    srcport = rng.integers(1024, 65536, size=n, dtype=np.int32)
    common_mask = rng.random(n) < 0.9
    n_common = int(common_mask.sum())
    dstport = np.empty(n, dtype=np.int32)
    dstport[common_mask] = rng.choice(COMMON_DST_PORTS, size=n_common, p=COMMON_DST_PROBS)
    dstport[~common_mask] = rng.integers(1024, 65536, size=n - n_common, dtype=np.int32)

    protocol = rng.choice(
        np.array([6, 17, 1], dtype=np.int8), size=n, p=[0.70, 0.25, 0.05]
    )
    packets = rng.integers(1, 500, size=n, dtype=np.int64)
    nbytes = packets * rng.integers(40, 1500, size=n, dtype=np.int64)

    start = task.month_start_epoch + rng.integers(
        0, task.month_seconds, size=n, dtype=np.int64
    )
    end = start + rng.integers(0, 600, size=n, dtype=np.int64)

    action = np.where(rng.random(n) < 0.08, "REJECT", "ACCEPT")
    status_roll = rng.random(n)
    log_status = np.select(
        [status_roll < 0.001, status_roll < 0.002],
        ["NODATA", "SKIPDATA"],
        default="OK",
    )

    account_idx = rng.integers(0, len(ACCOUNT_IDS), size=n)
    eni_idx = rng.integers(0, len(ENI_IDS), size=n)

    df = (
        pl.DataFrame(
            {
                "sa": src[0],
                "sb": src[1],
                "sc": src[2],
                "sd": src[3],
                "da": dst[0],
                "db": dst[1],
                "dc": dst[2],
                "dd": dst[3],
                "account_id": np.take(ACCOUNT_IDS, account_idx),
                "id": np.take(ENI_IDS, eni_idx),
                "srcport": srcport,
                "dstport": dstport,
                "protocol": protocol,
                "packets": packets,
                "nbytes": nbytes,
                "start": start,
                "end": end,
                "action": action,
                "log_status": log_status,
            }
        )
        .select(
            pl.Series("version", np.full(n, 2, dtype=np.int8)),
            pl.col("account_id").cast(pl.Utf8),
            pl.col("id").cast(pl.Utf8),
            pl.format("{}.{}.{}.{}", pl.col("sa"), pl.col("sb"), pl.col("sc"), pl.col("sd")).alias(
                "srcaddr"
            ),
            pl.format("{}.{}.{}.{}", pl.col("da"), pl.col("db"), pl.col("dc"), pl.col("dd")).alias(
                "dstaddr"
            ),
            pl.col("srcport"),
            pl.col("dstport"),
            pl.col("protocol"),
            pl.col("packets"),
            pl.col("nbytes").alias("bytes"),
            pl.col("start"),
            pl.col("end"),
            pl.col("action").cast(pl.Utf8),
            pl.col("log_status").cast(pl.Utf8),
        )
    )

    out_dir = _OUT_DIR / f"year={task.year}" / f"month={task.month:02d}"
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"part-{task.task_id:06d}.parquet"
    tmp_path = path.with_name(path.name + ".tmp")

    table = df.to_arrow()
    pq.write_table(
        table,
        tmp_path,
        compression=_COMPRESSION,
        row_group_size=min(_ROW_GROUP_SIZE, n),
        use_dictionary=True,
    )
    os.replace(tmp_path, path)
    return task.task_id, n, str(path)


def _month_windows(start_year: int, start_month: int, num_months: int) -> list[tuple[int, int, int, int]]:
    windows: list[tuple[int, int, int, int]] = []
    year, month = start_year, start_month
    for _ in range(num_months):
        start = datetime(year, month, 1, tzinfo=timezone.utc)
        next_year, next_month = (year + 1, 1) if month == 12 else (year, month + 1)
        end = datetime(next_year, next_month, 1, tzinfo=timezone.utc)
        windows.append(
            (
                year,
                month,
                int(start.timestamp()),
                int((end - start).total_seconds()),
            )
        )
        year, month = next_year, next_month
    return windows


def _build_tasks(
    rows: int,
    batch_size: int,
    start_year: int,
    start_month: int,
    num_months: int,
    seed: int,
) -> list[Task]:
    windows = _month_windows(start_year, start_month, num_months)
    rows_per_month, remainder = divmod(rows, len(windows))

    tasks: list[Task] = []
    task_id = 0
    for i, (year, month, month_start, month_seconds) in enumerate(windows):
        month_rows = rows_per_month + (1 if i < remainder else 0)
        offset = 0
        while offset < month_rows:
            n = min(batch_size, month_rows - offset)
            tasks.append(
                Task(
                    task_id=task_id,
                    year=year,
                    month=month,
                    n_rows=n,
                    month_start_epoch=month_start,
                    month_seconds=month_seconds,
                    seed=seed + task_id,
                )
            )
            task_id += 1
            offset += n
    return tasks


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate synthetic AWS VPC flow logs as partitioned Parquet."
    )
    parser.add_argument(
        "--rows",
        type=int,
        default=int(os.environ.get("FLOWLOG_ROWS", str(DEFAULT_ROWS))),
        help=f"Total number of rows to generate (default {DEFAULT_ROWS:,}, max {MAX_ROWS:,}).",
    )
    parser.add_argument(
        "--output-dir",
        default=os.environ.get("FLOWLOG_OUTPUT_DIR", DEFAULT_OUTPUT_DIR),
        help="Root output directory for year=/month= partitions.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=int(os.environ.get("FLOWLOG_BATCH_SIZE", str(DEFAULT_BATCH_SIZE))),
        help="Rows per worker batch (bounds per-worker memory).",
    )
    parser.add_argument(
        "--row-group-size",
        type=int,
        default=int(os.environ.get("FLOWLOG_ROW_GROUP_SIZE", str(DEFAULT_ROW_GROUP_SIZE))),
        help="Parquet row group size.",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=int(os.environ.get("FLOWLOG_WORKERS", str(min(8, os.cpu_count() or 1)))),
        help="Number of worker processes.",
    )
    parser.add_argument(
        "--num-months",
        type=int,
        default=int(os.environ.get("FLOWLOG_NUM_MONTHS", "24")),
        help="Number of monthly partitions (starting at --start-year/--start-month).",
    )
    parser.add_argument(
        "--start-year",
        type=int,
        default=int(os.environ.get("FLOWLOG_START_YEAR", "2024")),
    )
    parser.add_argument(
        "--start-month",
        type=int,
        default=int(os.environ.get("FLOWLOG_START_MONTH", "1")),
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=int(os.environ.get("FLOWLOG_SEED", "42")),
    )
    parser.add_argument(
        "--compression",
        default=os.environ.get("FLOWLOG_COMPRESSION", "zstd"),
        choices=["zstd", "snappy", "gzip", "none"],
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Delete the existing output directory before generating.",
    )
    return parser.parse_args()


def main() -> None:
    args = _parse_args()
    if not 1 <= args.rows <= MAX_ROWS:
        raise SystemExit(f"--rows must be between 1 and {MAX_ROWS:,}.")
    if args.batch_size < 1:
        raise SystemExit("--batch-size must be at least 1.")
    if args.row_group_size < 1:
        raise SystemExit("--row-group-size must be at least 1.")
    if args.workers < 1:
        raise SystemExit("--workers must be at least 1.")
    if args.num_months < 1:
        raise SystemExit("--num-months must be at least 1.")
    if not 1 <= args.start_month <= 12:
        raise SystemExit("--start-month must be between 1 and 12.")

    output_dir = Path(args.output_dir)
    if output_dir.exists():
        if args.overwrite:
            shutil.rmtree(output_dir)
        elif any(output_dir.iterdir()):
            raise SystemExit(
                f"Output directory {output_dir} is not empty; pass --overwrite to replace it."
            )
    output_dir.mkdir(parents=True, exist_ok=True)

    tasks = _build_tasks(
        rows=args.rows,
        batch_size=args.batch_size,
        start_year=args.start_year,
        start_month=args.start_month,
        num_months=args.num_months,
        seed=args.seed,
    )

    workers = min(args.workers, len(tasks))
    print(
        f"Generating {args.rows:,} rows across {args.num_months} monthly partitions "
        f"in {len(tasks)} batch(es) using {workers} worker(s); output: {output_dir}",
        flush=True,
    )

    ctx = mp.get_context("spawn")
    start_time = time.perf_counter()
    done_rows = 0
    done_tasks = 0
    total_tasks = len(tasks)
    report_every = max(1, min(100, total_tasks // 20))

    with ctx.Pool(
        processes=workers,
        initializer=_init_worker,
        initargs=(str(output_dir), args.compression, args.row_group_size),
    ) as pool:
        for _, n_rows, _ in pool.imap_unordered(_generate_and_write, tasks, chunksize=1):
            done_rows += n_rows
            done_tasks += 1
            if done_tasks % report_every == 0 or done_tasks == total_tasks:
                elapsed = time.perf_counter() - start_time
                rate = done_rows / elapsed if elapsed > 0 else 0.0
                pct = 100.0 * done_rows / args.rows
                print(
                    f"  {done_rows:,}/{args.rows:,} rows ({pct:5.1f}%) | "
                    f"{done_tasks}/{total_tasks} batches | {rate:,.0f} rows/s",
                    flush=True,
                )

    elapsed = time.perf_counter() - start_time
    parquet_files = sum(1 for _ in output_dir.rglob("*.parquet"))
    print(
        f"Done: wrote {done_rows:,} rows to {parquet_files} Parquet file(s) "
        f"in {elapsed:.2f}s ({done_rows / elapsed:,.0f} rows/s).",
        flush=True,
    )


if __name__ == "__main__":
    main()
