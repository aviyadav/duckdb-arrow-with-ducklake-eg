#!/usr/bin/env python3
"""Benchmark read-only DuckDB Parquet verification queries with Polars."""

import json
import os
import resource
import sys
import time
from pathlib import Path
import duckdb
import polars as pl
from dotenv import load_dotenv

load_dotenv()

DATA_DIR = os.environ.get("DATA_DIR", "base_flowlogs_partitioned")
RUNS = int(os.environ.get("BENCH_RUNS", "3"))
OUTPUT_FORMAT = os.environ.get("BENCH_FORMAT", "table").strip().lower()
SHOW_ROWS = os.environ.get("BENCH_SHOW_ROWS", "1").strip().lower() in {
    "1",
    "true",
    "yes",
}
DUCKDBRC_PATH = Path(
    os.environ.get("DUCKDBRC", Path(__file__).resolve().parent / ".duckdbrc")
)


def load_duckdbrc_statements(path: Path) -> list[str]:
    """Parse SQL statements (e.g. SET ...) from a DuckDB CLI config file."""
    if not path.is_file():
        return []
    statements: list[str] = []
    buffer: list[str] = []
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or line.startswith("--"):
            continue
        if line.startswith("."):
            # DuckDB CLI meta-commands are not valid SQL; skip them.
            continue
        buffer.append(line)
        joined = " ".join(buffer)
        if ";" not in joined:
            continue
        parts = joined.split(";")
        for part in parts[:-1]:
            stmt = part.strip()
            if stmt:
                statements.append(stmt)
        remainder = parts[-1].strip()
        buffer = [remainder] if remainder else []
    remaining = " ".join(buffer).strip()
    if remaining:
        statements.append(remaining)
    return statements


DUCKDBRC_STATEMENTS = load_duckdbrc_statements(DUCKDBRC_PATH)


def run_once(data_dir: str) -> tuple[float, pl.DataFrame, dict[str, str]]:
    """Execute one timed query and return (elapsed_seconds, dataframe, settings)."""
    con = duckdb.connect()
    try:
        for statement in DUCKDBRC_STATEMENTS:
            con.execute(statement)

        settings_rows = con.execute(
            "SELECT current_setting('memory_limit'), current_setting('threads'), "
            "current_setting('temp_directory')"
        ).fetchall()[0]
        settings = {
            "memory_limit": str(settings_rows[0]),
            "threads": str(settings_rows[1]),
            "temp_directory": str(settings_rows[2]),
        }

        query = f"""
            SELECT
                year,
                month,
                COUNT(*) AS row_count,
                COUNT(DISTINCT id) AS unique_enis
            FROM read_parquet(
                '{data_dir}/*/*/*.parquet',
                hive_partitioning = true
            )
            GROUP BY year, month
            ORDER BY year DESC, month DESC
        """
        t0 = time.perf_counter()
        result = con.sql(query).pl()
        elapsed_s = time.perf_counter() - t0
        return elapsed_s, result, settings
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

    timings: list[float] = []
    last_df: pl.DataFrame | None = None
    last_settings: dict[str, str] = {}

    for _ in range(RUNS):
        elapsed_s, last_df, last_settings = run_once(DATA_DIR)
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
            "data_dir": DATA_DIR,
            "runs": RUNS,
            "rows": rows,
            "elapsed_s_runs": timings,
            "elapsed_s_median": median_s,
            "warm_elapsed_s_median": warm_median_s,
            "peak_rss_mib": round(rss_mib, 2),
            "duckdbrc": str(DUCKDBRC_PATH),
            "duckdb_settings": last_settings,
        }
        if SHOW_ROWS:
            payload["query_output"] = last_df.to_dicts()
        print(json.dumps(payload))
        return

    runs_str = ", ".join(f"{t:.4f}s" for t in timings)
    settings_str = ", ".join(f"{k}={v}" for k, v in last_settings.items())
    summary_rows = [
        ["DuckDB Version", f"`{duckdb.__version__}`"],
        ["Data Directory", f"`{DATA_DIR}`"],
        ["DuckDB Config", f"`{DUCKDBRC_PATH}`"],
        ["DuckDB Settings", settings_str],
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
        str_rows = [
            [
                f"{v:,}"
                if isinstance(v, int) and col in {"row_count", "unique_enis"}
                else str(v)
                for col, v in zip(cols, row)
            ]
            for row in last_df.iter_rows()
        ]
        aligns = [
            "right" if col in {"year", "month", "row_count", "unique_enis"} else "left"
            for col in cols
        ]
        print("\n### Query Output\n")
        print(format_markdown_table(cols, str_rows, aligns))


if __name__ == "__main__":
    main()
