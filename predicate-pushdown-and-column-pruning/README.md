# Predicate Pushdown and Column Pruning with DuckDB

A small benchmark harness for measuring DuckDB Parquet scan behaviour — full verification scans, predicate pushdown, and column pruning — over partitioned synthetic AWS VPC flow logs.

### Predicate Pushdown and Column Pruning

Predicate Pushdown and Column Pruning are two query optimization techniques used by DuckDB when reading data, particularly Parquet files.

Both techniques aim to reduce the amount of data DuckDB needs to read and process, thereby significantly improving query performance.

They solve two different problems. Predicate Pushdown reads fewer rows, and Column Pruning reads fewer columns.

#### Predicate Pushdown Example
I have circa 1.7 billion rows in my AWS VPC Parquet files. When I fire a query like 

```sql
SELECT *
FROM read_parquet('flowlogs/*.parquet')
WHERE action = 'ACCEPT';
```

Instead of reading all Parquet data, applying the WHERE filter, and returning matching records, DuckDB inspects the metadata, which contains the row group statistics, and skips row groups that cannot match (any groups without ACCEPT), and then returns matching records.

Predicate Pushdown does not guarantee that entire row groups can be skipped. If the data is poorly organized, or the statistics cannot eliminate a row group, DuckDB may still need to read it.

#### Column Pruning Example
My Parquet files have 16 columns. If my query is:

```sql
SELECT
    srcaddr,
    dstaddr,
    bytes
FROM read_parquet('flowlogs/*.parquet');
```

Without Column Pruning, DuckDB will read all 16 columns, discard the 13 it does not need for the query, and return the three columns it needs.

With Column Pruning, DuckDB reads only the three columns it needs and returns a result. This avoids lots of I/O.


#### Even Better
For best results, combining the two gives better results. With a query like:

```sql
SELECT
    srcaddr,
    dstaddr,
    SUM(bytes) AS total_bytes
FROM read_parquet('flowlogs/*.parquet')
WHERE action = 'ACCEPT'
GROUP BY srcaddr, dstaddr;
```


## Project layout

| File | Purpose |
| --- | --- |
| `generate_flowlogs.py` | Generates synthetic VPC flow logs as hive-partitioned Parquet (`year=YYYY/month=MM/part-NNNNNN.parquet`) using Polars, NumPy, and PyArrow. |
| `predicate_pushdown.py` | Runs timed DuckDB queries in `verify` or `pushdown` mode and reports Markdown/JSON timings and peak RSS. |
| `data/base_flowlogs_partitioned/` | Generated dataset (24 monthly partitions, 120 Parquet files, 100,000 rows, ~4.6 MiB with zstd). |
| `.env` | Runtime configuration (dataset size, data directory, DuckDB limits, output format). |
| `pyproject.toml` / `uv.lock` | Project metadata and locked dependencies. |

## Requirements

- Python 3.15 (project setting) via `uv`
- DuckDB 2.0.1 (or 1.5.6 for the comparison run)
- `polars`, `pyarrow`, `python-dotenv`, `numpy`

### Why the one-liner needs `python-dotenv`

The script imports `from dotenv import load_dotenv`. When run with `uv run --no-project --with ...`, the project environment is not installed; the import only succeeds if `python-dotenv` is in the `--with` list or a compatible `./.venv` is present. Pass it explicitly so the command works on a clean checkout:

```sh
uv run --no-project --python 3.15 \
  --with "duckdb==2.0.1" --with polars --with pyarrow --with python-dotenv \
  python predicate_pushdown.py
```

### DuckDB spill directory

`DUCKDB_TEMP_DIR` must point to a writable directory. The script creates it with `os.makedirs` before connecting. The previous default `/mnt/data/duckdb_tmp` fails on machines without a writable `/mnt/data` (`PermissionError`). This repository configures `DUCKDB_TEMP_DIR=tmp/duckdb_tmp` in `.env`, and the script defaults to `/tmp/duckdb_tmp` when the variable is unset.

## Usage

### Verify mode (default)

Counts rows and distinct ENIs per `year`/`month` partition:

```sh
uv run --no-project --python 3.15 \
  --with "duckdb==2.0.1" --with polars --with pyarrow --with python-dotenv \
  python predicate_pushdown.py
```

### Predicate pushdown / column pruning mode

Filters on `action = 'ACCEPT'` and `TRY_CAST(bytes AS BIGINT) >= BENCH_MIN_BYTES`, projects `srcaddr, dstaddr, dstport`, and computes aggregates per partition:

```sh
BENCH_MODE=pushdown BENCH_RUNS=20 \
uv run --no-project --python 3.15 \
  --with "duckdb==2.0.1" --with polars --with pyarrow --with python-dotenv \
  python predicate_pushdown.py
```

### Regenerating the dataset

```sh
uv run --no-project --python 3.15 \
  --with polars --with pyarrow --with numpy --with python-dotenv \
  python generate_flowlogs.py --rows 1000000 --num-months 24 --overwrite
```

Useful generator flags: `--rows`, `--output-dir`, `--batch-size`, `--row-group-size`, `--workers`, `--num-months`, `--start-year`, `--start-month`, `--seed`, `--compression` (`zstd`, `snappy`, `gzip`, `none`), `--overwrite`.

## Configuration

All settings can be set in `.env` or the environment.

| Variable | Default | Description |
| --- | --- | --- |
| `DATA_DIR` | `data/base_flowlogs_partitioned` | Root of the partitioned Parquet dataset |
| `BENCH_MODE` | `verify` | `verify` or `pushdown` |
| `BENCH_RUNS` | `3` | Number of timed repetitions |
| `BENCH_FORMAT` | `table` | Output format: `table` or `json` |
| `BENCH_SHOW_ROWS` | `1` | Include query result rows in output |
| `DUCKDB_MEMORY_LIMIT` | `8GB` | DuckDB `memory_limit` |
| `DUCKDB_THREADS` | `4` | DuckDB `threads` |
| `DUCKDB_TEMP_DIR` | `/tmp/duckdb_tmp` | DuckDB spill directory (must be writable) |
| `BENCH_FILTER_COL` | `action` | Column used for the equality predicate |
| `BENCH_ACTION` | `ACCEPT` | Value compared against `BENCH_FILTER_COL` |
| `BENCH_BYTES_COL` | `bytes` | Column cast to BIGINT for the byte threshold |
| `BENCH_MIN_BYTES` | `0` | Minimum byte value |
| `BENCH_PROJ_COLS` | `srcaddr,dstaddr,dstport` | Comma-separated projected columns |

Generator variables: `FLOWLOG_ROWS`, `FLOWLOG_OUTPUT_DIR`, `FLOWLOG_BATCH_SIZE`, `FLOWLOG_ROW_GROUP_SIZE`, `FLOWLOG_WORKERS`, `FLOWLOG_NUM_MONTHS`, `FLOWLOG_START_YEAR`, `FLOWLOG_START_MONTH`, `FLOWLOG_SEED`, `FLOWLOG_COMPRESSION`.

## DuckDB 1.5.6 vs 2.0.1 performance comparison

Measured on the included dataset (24 monthly partitions, 120 Parquet files, 100,000 rows, 4.6 MiB, zstd), Linux x86_64, 4 DuckDB threads, 8 GB memory limit, 20 runs per mode, warm-cache medians.

Both versions were benchmarked on **Python 3.13** because DuckDB 1.5.6 ships no `cp315` wheel (on Python 3.15 `uv` falls back to a source build). Using the same interpreter keeps the comparison fair. Install with `--with python-dotenv`.

| Mode | DuckDB | Median (s) | Warm median (s) | Peak RSS (MiB) | Relative (warm) |
| --- | --- | ---: | ---: | ---: | ---: |
| `verify` | 1.5.6 | 0.0089 | 0.0086 | 157.06 | baseline |
| `verify` | 2.0.1 | 0.0083 | 0.0082 | 152.96 | ~5% faster |
| `pushdown` | 1.5.6 | 0.0111 | 0.0110 | 161.93 | baseline |
| `pushdown` | 2.0.1 | 0.0132 | 0.0132 | 162.37 | ~20% slower |

First-run (cold-start) timings were also recorded: `verify` 0.026 s (1.5.6) vs 0.056 s (2.0.1); `pushdown` 0.026 s (1.5.6) vs 0.046 s (2.0.1).

### Observations

- **Verification scan:** 2.0.1 is marginally faster (~5%) with slightly lower peak RSS.
- **Pushdown query:** 1.5.6 is ~20% faster on this workload; the difference is in the low-millisecond range and likely reflects scan/filter scheduling changes in 2.0 rather than a structural regression.
- **Caveat:** With only 100,000 rows (4.6 MiB), absolute runtimes are dominated by query setup and file-open overhead. Treat the percentage deltas as directional; increase `FLOWLOG_ROWS` (up to 1.5 billion) to measure throughput-limited behaviour.

### Reproduce

```sh
# 1.5.6 (use Python 3.13 — no 3.15 wheel)
BENCH_MODE=verify BENCH_RUNS=20 \
uv run --no-project --python 3.13 \
  --with "duckdb==1.5.6" --with polars --with pyarrow --with python-dotenv \
  python predicate_pushdown.py

# 2.0.1
BENCH_MODE=verify BENCH_RUNS=20 \
uv run --no-project --python 3.13 \
  --with "duckdb==2.0.1" --with polars --with pyarrow --with python-dotenv \
  python predicate_pushdown.py
```

Swap `BENCH_MODE=verify` for `BENCH_MODE=pushdown` to reproduce the predicate-pushdown numbers.

### Time for Predicate Pushdown

```bash
for ver in 1.5.6 2.0.1; do
BENCH_MODE=pushdown \
BENCH_FILTER_COL=action \
BENCH_ACTION=REJECT \
BENCH_BYTES_COL=bytes \
BENCH_MIN_BYTES=1024 \
BENCH_PROJ_COLS=srcaddr,dstaddr,dstport \
BENCH_RUNS=5 \
BENCH_FORMAT=json \
BENCH_SHOW_ROWS=0 \
uv run --no-project --python 3.13 --with "duckdb==${ver}" --with polars --with pyarrow --with python-dotenv \
python predicate_pushdown.py | tail -n 1
done
```
