#!/usr/bin/env python3
"""Benchmark read-only DuckDB Parquet queries (verification & predicate pushdown) with Polars."""

import json
import os
import re
import resource
import sys
import time
import duckdb
import polars as pl

from dotenv import load_dotenv

load_dotenv()

DATA_DIR = os.environ.get("DATA_DIR", "base_flowlogs_partitioned")
BENCH_MODE = os.environ.get("BENCH_MODE", "verify").strip().lower()
RUNS = int(os.environ.get("BENCH_RUNS", "3"))
OUTPUT_FORMAT = os.environ.get("BENCH_FORMAT", "table").strip().lower()
SHOW_ROWS = os.environ.get("BENCH_SHOW_ROWS", "1").strip().lower() in {
    "1",
    "true",
    "yes",
}

# DuckDB resource limits (matching .duckdbrc, independent of CLI auto-loading)
DUCKDB_MEMORY_LIMIT = os.environ.get("DUCKDB_MEMORY_LIMIT", "8GB").strip()
DUCKDB_THREADS = os.environ.get("DUCKDB_THREADS", "4").strip()
DUCKDB_TEMP_DIR = os.environ.get("DUCKDB_TEMP_DIR", "/tmp/duckdb_tmp").strip()

# Predicate-pushdown / projection parameters (used when BENCH_MODE=pushdown)
FILTER_COL = os.environ.get("BENCH_FILTER_COL", "action").strip()
FILTER_ACTION = os.environ.get("BENCH_ACTION", "ACCEPT").strip()
BYTES_COL = os.environ.get("BENCH_BYTES_COL", "bytes").strip()
MIN_BYTES = int(os.environ.get("BENCH_MIN_BYTES", "0"))
PROJ_COLS_RAW = os.environ.get("BENCH_PROJ_COLS", "srcaddr,dstaddr,dstport")

IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def validate_ident(name: str, label: str) -> str:
    """Ensure SQL identifiers only contain safe unquoted identifier characters."""
    if not IDENT_RE.match(name):
        raise ValueError(f"Invalid SQL identifier for {label}: {name!r}")
    return name


def escape_sql_literal(value: str) -> str:
    """Escape single quotes for SQL string literals."""
    return "'" + value.replace("'", "''") + "'"


def build_query(data_dir: str, mode: str) -> str:
    """Construct the SQL query for either verification or predicate-pushdown mode."""
    parquet_glob = f"{data_dir}/*/*/*.parquet"

    if mode == "verify":
        return f"""
            SELECT
                year,
                month,
                COUNT(*) AS row_count,
                COUNT(DISTINCT id) AS unique_enis
            FROM read_parquet(
                '{parquet_glob}',
                hive_partitioning = true
            )
            GROUP BY year, month
            ORDER BY year DESC, month DESC
        """

    if mode == "pushdown":
        filter_col = validate_ident(FILTER_COL, "BENCH_FILTER_COL")
        bytes_col = validate_ident(BYTES_COL, "BENCH_BYTES_COL")
        proj_cols = [
            validate_ident(col.strip(), "BENCH_PROJ_COLS")
            for col in PROJ_COLS_RAW.split(",")
            if col.strip()
        ]
        if not proj_cols:
            raise ValueError("BENCH_PROJ_COLS must contain at least one column.")

        action_literal = escape_sql_literal(FILTER_ACTION)
        bytes_expr = f"TRY_CAST({bytes_col} AS BIGINT)"

        return f"""
            SELECT
                year,
                month,
                {filter_col} AS filter_value,
                COUNT(*) AS matched_rows,
                SUM({bytes_expr}) AS total_bytes,
                APPROX_COUNT_DISTINCT({proj_cols[0]}) AS approx_distinct_{proj_cols[0]}
            FROM read_parquet(
                '{parquet_glob}',
                hive_partitioning = true,
                union_by_name = true
            )
            WHERE {filter_col} = {action_literal}
              AND {bytes_expr} >= {MIN_BYTES}
            GROUP BY year, month, {filter_col}
            ORDER BY year DESC, month DESC, total_bytes DESC
            LIMIT 25
        """

    raise ValueError(f"Unsupported BENCH_MODE={mode!r}. Expected 'verify' or 'pushdown'.")


def run_once(data_dir: str, query: str) -> tuple[float, pl.DataFrame]:
    """Execute one timed query with explicit DuckDB config and return (elapsed_seconds, dataframe)."""
    os.makedirs(DUCKDB_TEMP_DIR, exist_ok=True)
    config = {
        "memory_limit": DUCKDB_MEMORY_LIMIT,
        "threads": DUCKDB_THREADS,
        "temp_directory": DUCKDB_TEMP_DIR,
    }
    con = duckdb.connect(config=config)
    try:
        t0 = time.perf_counter()
        result = con.sql(query).pl()
        elapsed_s = time.perf_counter() - t0
        return elapsed_s, result
    finally:
        con.close()


def format_markdown_table(
    headers: list[str],
    rows: list[list[str]],
    alignments: list[str] | None = None,
) -> str:
    """Render a Markdown table with padded columns and aligned pipes."""
    col_count = len(headers)
    aligns = alignments or ["left"] * col_count
    widths = [
        max(len(headers[i]), *(len(r[i]) for r in rows)) if rows else len(headers[i])
        for i in range(col_count)
    ]

    def fmt_row(cells: list[str]) -> str:
        parts = []
        for i, cell in enumerate(cells):
            if aligns[i] == "right":
                parts.append(cell.rjust(widths[i]))
            else:
                parts.append(cell.ljust(widths[i]))
        return "| " + " | ".join(parts) + " |"

    sep_parts = []
    for i, w in enumerate(widths):
        if aligns[i] == "right":
            sep_parts.append("-" * max(w - 1, 3) + ":")
        else:
            sep_parts.append(":" + "-" * max(w - 1, 3))
    separator = "| " + " | ".join(sep_parts) + " |"

    return "\n".join([fmt_row(headers), separator, *(fmt_row(r) for r in rows)])


def peak_rss_mib() -> float:
    """Return peak resident set size (MiB) for the current process."""
    max_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if sys.platform == "darwin":
        return max_rss / (1024 * 1024)
    return max_rss / 1024


def main() -> None:
    if RUNS < 1:
        raise ValueError("BENCH_RUNS must be at least 1.")

    query = build_query(DATA_DIR, BENCH_MODE)
    timings: list[float] = []
    last_df: pl.DataFrame | None = None

    for _ in range(RUNS):
        elapsed_s, last_df = run_once(DATA_DIR, query)
        timings.append(round(elapsed_s, 4))

    assert last_df is not None
    rows = last_df.height

    sorted_timings = sorted(timings)
    median_s = sorted_timings[len(sorted_timings) // 2]
    warm_timings = timings[1:] if len(timings) > 1 else timings
    warm_median_s = sorted(warm_timings)[len(warm_timings) // 2]
    rss_mib = peak_rss_mib()

    if OUTPUT_FORMAT == "json":
        payload = {
            "duckdb_version": duckdb.__version__,
            "mode": BENCH_MODE,
            "data_dir": DATA_DIR,
            "config": {
                "memory_limit": DUCKDB_MEMORY_LIMIT,
                "threads": DUCKDB_THREADS,
                "temp_directory": DUCKDB_TEMP_DIR,
            },
            "runs": RUNS,
            "rows": rows,
            "elapsed_s_runs": timings,
            "elapsed_s_median": median_s,
            "warm_elapsed_s_median": warm_median_s,
            "peak_rss_mib": round(rss_mib, 2),
        }
        if SHOW_ROWS:
            payload["query_output"] = last_df.to_dicts()
        print(json.dumps(payload, default=str))
        return

    runs_str = ", ".join(f"{t:.4f}s" for t in timings)
    summary_rows = [
        ["DuckDB Version", f"`{duckdb.__version__}`"],
        ["Mode", f"`{BENCH_MODE}`"],
        ["Data Directory", f"`{DATA_DIR}`"],
        ["Memory Limit", f"`{DUCKDB_MEMORY_LIMIT}`"],
        ["Threads", f"`{DUCKDB_THREADS}`"],
        ["Temp Directory", f"`{DUCKDB_TEMP_DIR}`"],
        ["Runs", str(RUNS)],
        ["Rows", str(rows)],
        ["Run Timings", runs_str],
        ["Median Runtime (s)", f"{median_s:.4f}"],
        ["Warm Median Runtime (s)", f"{warm_median_s:.4f}"],
        ["Peak RSS (MiB)", f"{rss_mib:.2f}"],
    ]
    print("\n" + format_markdown_table(["Metric", "Value"], summary_rows))

    if SHOW_ROWS:
        cols = list(last_df.columns)
        numeric_cols = {
            "year",
            "month",
            "row_count",
            "unique_enis",
            "matched_rows",
            "total_bytes",
        }
        str_rows = [
            [
                f"{v:,}" if isinstance(v, int) and col in numeric_cols else str(v)
                for col, v in zip(cols, row)
            ]
            for row in last_df.iter_rows()
        ]
        aligns = ["right" if col in numeric_cols else "left" for col in cols]
        print("\n### Query Output\n")
        print(format_markdown_table(cols, str_rows, aligns))


if __name__ == "__main__":
    main()
