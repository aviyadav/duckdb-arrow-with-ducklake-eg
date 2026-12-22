#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

BENCH_SCRIPT="${BENCH_SCRIPT:-${SCRIPT_DIR}/bench_verification.py}"
DATA_DIR="${DATA_DIR:-data/base_flowlogs_partitioned}"
BENCH_RUNS="${BENCH_RUNS:-3}"
DUCKDB_155="${DUCKDB_155:-1.5.5}"
DUCKDB_201="${DUCKDB_201:-2.0.1}"
PYTHON_155="${PYTHON_155:-3.13}"
PYTHON_201="${PYTHON_201:-3.15}"

run_version() {
    local version="$1"
    local python_version="$2"
    DATA_DIR="$DATA_DIR" \
    BENCH_RUNS="$BENCH_RUNS" \
    BENCH_FORMAT="json" \
    BENCH_SHOW_ROWS="0" \
        uv run --no-project --python "$python_version" \
            --with "duckdb==${version}" \
            --with polars \
            --with pyarrow \
            --with python-dotenv \
            python "$BENCH_SCRIPT" \
        | tail -n 1
}

json_155="$(run_version "$DUCKDB_155" "$PYTHON_155")"
json_201="$(run_version "$DUCKDB_201" "$PYTHON_201")"

JSON_155="$json_155" \
JSON_201="$json_201" \
DUCKDB_155_VERSION="$DUCKDB_155" \
DUCKDB_201_VERSION="$DUCKDB_201" \
    uv run --no-project --python "$PYTHON_201" python - <<'PY'
import json
import os

d1 = json.loads(os.environ["JSON_155"])
d2 = json.loads(os.environ["JSON_201"])
v1 = os.environ["DUCKDB_155_VERSION"]
v2 = os.environ["DUCKDB_201_VERSION"]
def fmt_delta(v2: float, v1: float, unit: str = "", pct: bool = True) -> str:
    diff = v2 - v1
    sign = "+" if diff >= 0 else ""
    if pct and v1 != 0:
        ratio = (diff / v1) * 100.0
        return f"{sign}{diff:.4f}{unit} ({sign}{ratio:.1f}%)"
    return f"{sign}{diff:.4f}{unit}"

def fmt_rss_delta(v2: float, v1: float) -> str:
    diff = v2 - v1
    sign = "+" if diff >= 0 else ""
    pct = (diff / v1) * 100.0 if v1 else 0.0
    return f"{sign}{diff:.2f} MiB ({sign}{pct:.1f}%)"

speedup = d1["elapsed_s_median"] / d2["elapsed_s_median"] if d2["elapsed_s_median"] else 0.0

rows = [
    ["Data Directory", f"`{d1['data_dir']}`", f"`{d2['data_dir']}`", "—"],
    ["Runs", str(d1["runs"]), str(d2["runs"]), "—"],
    ["Rows", str(d1["rows"]), str(d2["rows"]), str(d2["rows"] - d1["rows"])],
    [
        "Run Timings",
        ", ".join(f"{t:.4f}s" for t in d1["elapsed_s_runs"]),
        ", ".join(f"{t:.4f}s" for t in d2["elapsed_s_runs"]),
        "—",
    ],
    [
        "Median Runtime (s)",
        f"{d1['elapsed_s_median']:.4f}",
        f"{d2['elapsed_s_median']:.4f}",
        fmt_delta(d2["elapsed_s_median"], d1["elapsed_s_median"], "s"),
    ],
    [
        "Warm Median Runtime (s)",
        f"{d1['warm_elapsed_s_median']:.4f}",
        f"{d2['warm_elapsed_s_median']:.4f}",
        fmt_delta(d2["warm_elapsed_s_median"], d1["warm_elapsed_s_median"], "s"),
    ],
    [
        "Peak RSS (MiB)",
        f"{d1['peak_rss_mib']:.2f}",
        f"{d2['peak_rss_mib']:.2f}",
        fmt_rss_delta(d2["peak_rss_mib"], d1["peak_rss_mib"]),
    ],
    [
        f"Speedup ({v1} / {v2})",
        "1.00x",
        f"{speedup:.2f}x",
        "faster" if speedup > 1 else ("slower" if speedup < 1 else "same"),
    ],
]

headers = ["Metric", f"DuckDB {v1}", f"DuckDB {v2}", f"Delta ({v2} vs {v1})"]
widths = [
    max(len(headers[i]), *(len(r[i]) for r in rows))
    for i in range(len(headers))
]

def fmt_row(cells: list[str]) -> str:
    return "| " + " | ".join(c.ljust(widths[i]) for i, c in enumerate(cells)) + " |"

sep = "| " + " | ".join(":" + "-" * max(w - 1, 3) for w in widths) + " |"
print("\n" + "\n".join([fmt_row(headers), sep, *(fmt_row(r) for r in rows)]))
PY
