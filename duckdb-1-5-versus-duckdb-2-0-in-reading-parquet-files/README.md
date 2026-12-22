# DuckDB 1.5.5 vs 2.0.1 — Parquet Read Verification Benchmark

Benchmark that compares DuckDB 1.5.5 and DuckDB 2.0.1 on a verification query over a large, hive-partitioned synthetic AWS VPC flow log dataset stored as Parquet.

The benchmark query counts rows and distinct network interfaces per `year`/`month` partition:

```sql
SELECT
    year,
    month,
    COUNT(*) AS row_count,
    COUNT(DISTINCT id) AS unique_enis
FROM read_parquet('<DATA_DIR>/*/*/*.parquet', hive_partitioning = true)
GROUP BY year, month
ORDER BY year DESC, month DESC
```

## Files

| File | Purpose |
| --- | --- |
| `generate_flowlogs.py` | Generates synthetic AWS VPC flow logs as partitioned Parquet using batched multiprocessing (`polars`, `pyarrow`, `numpy`). Supports up to 1.5 billion rows with bounded memory. |
| `bench_verification.py` | Runs the verification query `BENCH_RUNS` times and reports timings, warm median, peak RSS, and query output. |
| `compare_duckdb.sh` | Runs `bench_verification.py` with DuckDB `1.5.5` (Python 3.13) and `2.0.1` (Python 3.15) via `uv run --no-project` and prints a comparison table. |
| `.env` | Default configuration for both the generator and the benchmark (loaded via `python-dotenv`). |
| `.duckdbrc` | DuckDB settings applied to every benchmark connection: 16 GB memory limit, 8 threads, temp directory. |
| `pyproject.toml` / `uv.lock` | Project dependencies: `duckdb`, `polars`, `pyarrow`, `numpy`, `python-dotenv`. |

## Output Data Layout

The generator writes Hive-partitioned Parquet readable by `bench_verification.py`:

```text
data/base_flowlogs_partitioned/
├── year=2024/
│   ├── month=01/part-000000.parquet
│   └── ...
└── year=2025/
    └── ...
```

Each file has the following columns (the standard AWS VPC flow log fields plus `id`):

| Column | Type | Description |
| --- | --- | --- |
| `version` | `INT8` | Flow log version (`2`) |
| `account_id` | `VARCHAR` | AWS account ID |
| `id` | `VARCHAR` | Network interface ID (`eni-...`) |
| `srcaddr` | `VARCHAR` | Source IPv4 address (RFC1918 ranges) |
| `dstaddr` | `VARCHAR` | Destination IPv4 address (RFC1918 ranges) |
| `srcport` | `INT32` | Source port |
| `dstport` | `INT32` | Destination port (common ports weighted) |
| `protocol` | `INT8` | 6 (TCP), 17 (UDP), or 1 (ICMP) |
| `packets` | `INT64` | Packet count |
| `bytes` | `INT64` | Byte count |
| `start` | `INT64` | Flow start, Unix epoch seconds |
| `end` | `INT64` | Flow end, Unix epoch seconds |
| `action` | `VARCHAR` | `ACCEPT` or `REJECT` |
| `log_status` | `VARCHAR` | `OK`, `NODATA`, or `SKIPDATA` |

`year` and `month` are provided by Hive partitioning from the directory path, not stored in the Parquet files.

## Requirements

- `uv` (used to manage dependencies and Python environments)
- `bash` (for `compare_duckdb.sh`)
- Python 3.13 and 3.15 available to `uv` (`duckdb==1.5.5` runs on Python 3.13; `duckdb==2.0.1` runs on Python 3.15; the project `.venv` uses Python 3.15)

## Setup

```bash
uv sync
```

`.env` is loaded automatically by both Python scripts. Real shell environment variables take precedence over `.env` values (`load_dotenv(override=False)`).

## Generate Data

The generator uses a spawn-based multiprocessing pool. Each worker generates one batch at a time, converts it to a Polars DataFrame / PyArrow table, writes a Parquet file, and releases it. Peak memory is bounded by roughly `workers × batch_size` rows, independent of the total row count (validated up to 1.5 billion rows).

### Default run (1,000,000 rows)

Every parameter has a default, so the generator can be run with no arguments:

```bash
.venv/bin/python generate_flowlogs.py --overwrite
```

This generates 1,000,000 rows into `data/base_flowlogs_partitioned` using the other `.env`/built-in defaults.

### Small test run (100,000 rows)

```bash
.venv/bin/python generate_flowlogs.py --rows 100000 --batch-size 1000 --workers 4 --overwrite
```

### Full 1.5 billion row dataset

```bash
.venv/bin/python generate_flowlogs.py \
  --rows 1500000000 \
  --batch-size 500000 \
  --workers 8 \
  --overwrite
```

With defaults (500,000 rows per batch, 24 monthly partitions), this produces 3,000 Parquet files. The 1.5 billion row dataset is approximately 42 GB on disk with `zstd` compression.

### Generator options

| Flag | Env var | Default | Description |
| --- | --- | --- | --- |
| `--rows` | `FLOWLOG_ROWS` | `1000000` | Total rows to generate (max `1,500,000,000`) |
| `--output-dir` | `FLOWLOG_OUTPUT_DIR` | `data/base_flowlogs_partitioned` | Root output directory |
| `--batch-size` | `FLOWLOG_BATCH_SIZE` | `500000` | Rows per worker batch (bounds memory) |
| `--row-group-size` | `FLOWLOG_ROW_GROUP_SIZE` | `250000` | Parquet row group size |
| `--workers` | `FLOWLOG_WORKERS` | `min(8, cpu_count)` | Worker processes |
| `--num-months` | `FLOWLOG_NUM_MONTHS` | `24` | Number of monthly partitions |
| `--start-year` | `FLOWLOG_START_YEAR` | `2024` | First partition year |
| `--start-month` | `FLOWLOG_START_MONTH` | `1` | First partition month |
| `--seed` | `FLOWLOG_SEED` | `42` | Base random seed |
| `--compression` | `FLOWLOG_COMPRESSION` | `zstd` | `zstd`, `snappy`, `gzip`, or `none` |
| `--overwrite` | — | off | Delete the existing output directory first |

CLI flags override `.env` values.

## Run the Benchmark

```bash
.venv/bin/python bench_verification.py
```

With environment overrides:

```bash
DATA_DIR=data/base_flowlogs_partitioned BENCH_RUNS=5 .venv/bin/python bench_verification.py
BENCH_FORMAT=json BENCH_SHOW_ROWS=0 .venv/bin/python bench_verification.py
```

Benchmark options:

| Flag / env var | Default | Description |
| --- | --- | --- |
| `DATA_DIR` | `base_flowlogs_partitioned` (`.env` sets `data/base_flowlogs_partitioned`) | Parquet dataset glob root |
| `BENCH_RUNS` | `3` | Number of timed runs |
| `BENCH_FORMAT` | `table` | Output format: `table` or `json` |
| `BENCH_SHOW_ROWS` | `1` | Include query result rows in output (`1`/`0`) |
| `DUCKDBRC` | `./.duckdbrc` | Path to the DuckDB config file applied before each timed query |

Before each timed query, `bench_verification.py` parses and executes the SQL statements from `.duckdbrc` (e.g. `SET memory_limit`, `SET threads`, `SET temp_directory`) on the DuckDB connection. The applied `memory_limit`, `threads`, and `temp_directory` values are shown in the benchmark output and included in JSON output.

## Compare DuckDB 1.5.5 vs 2.0.1

```bash
bash compare_duckdb.sh
```

The script runs the benchmark against `duckdb==1.5.5` on Python 3.13 and `duckdb==2.0.1` on Python 3.15 in isolated `uv run --no-project` environments and prints a Markdown comparison table (runtime, warm median, peak RSS, speedup).

> DuckDB `2.0.2` is not yet published on PyPI (only `2.0.1` and `2.0.2.dev*` prereleases exist as of this writing). Once `2.0.2` is available, run `DUCKDB_202=2.0.2 bash compare_duckdb.sh` or change the default in the script.

Each isolated run installs all runtime dependencies explicitly because `--no-project` ignores `pyproject.toml`:

```bash
BENCH_RUNS=5 uv run --no-project --python 3.13 \
  --with "duckdb==1.5.5" \
  --with polars \
  --with pyarrow \
  --with python-dotenv \
  python bench_verification.py
```

```bash
BENCH_RUNS=5 uv run --no-project --python 3.15 \
  --with "duckdb==2.0.1" \
  --with polars \
  --with pyarrow \
  --with python-dotenv \
  python bench_verification.py
```

Comparison script options (environment variables):

| Variable | Default | Description |
| --- | --- | --- |
| `BENCH_RUNS` | `3` | Timed runs per DuckDB version |
| `DATA_DIR` | `data/base_flowlogs_partitioned` | Dataset path |
| `BENCH_SCRIPT` | `./bench_verification.py` | Benchmark script to run |
| `DUCKDB_155` | `1.5.5` | DuckDB version for the first run |
| `DUCKDB_202` | `2.0.1` | DuckDB version for the second run |
| `PYTHON_155` | `3.13` | Python used for DuckDB 1.5.5 |
| `PYTHON_201` | `3.15` | Python used for DuckDB 2.0.1 |

Quick smoke test with a single run per version:

```bash
BENCH_RUNS=1 bash compare_duckdb.sh
```

> **Why a pinned Python for 1.5.5?** With `uv run --no-project`, `uv` otherwise selects the system Python (3.14/3.15), for which `duckdb==1.5.5` has no prebuilt wheel. That makes `uv` fall back to a long C++ source build, which looks like the command is hanging. DuckDB 2.0.x supports Python 3.15 directly.

## `.env` Reference

```dotenv
# Synthetic VPC flow log generator (generate_flowlogs.py)
FLOWLOG_ROWS=1000000
FLOWLOG_OUTPUT_DIR=data/base_flowlogs_partitioned
FLOWLOG_BATCH_SIZE=500000
FLOWLOG_ROW_GROUP_SIZE=250000
FLOWLOG_WORKERS=8
FLOWLOG_NUM_MONTHS=24
FLOWLOG_START_YEAR=2024
FLOWLOG_START_MONTH=1
FLOWLOG_SEED=42
FLOWLOG_COMPRESSION=zstd

# Benchmark verification (bench_verification.py)
DATA_DIR=data/base_flowlogs_partitioned
BENCH_RUNS=3
BENCH_FORMAT=table
BENCH_SHOW_ROWS=1
```
