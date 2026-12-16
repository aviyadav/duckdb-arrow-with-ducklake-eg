# DuckDB 2.0 vs Polars 2.2 on Limited Memory

A reproducible benchmark comparing **DuckDB 2.0** and **Polars 2.2** on larger-than-RAM analytical workloads under strict Docker memory limits. Each query is executed across progressively tighter memory ceilings (6 GB down to 1 GB) to measure survivability, execution time, peak resident memory, and out-of-core disk spilling.

## Objective

Modern single-node analytical engines increasingly advertise out-of-core (larger-than-RAM) execution, allowing queries whose working set exceeds available memory to spill intermediate state to disk instead of crashing. The objective of this exercise is to:

1. **Test out-of-core resilience under hard memory caps**: Determine how gracefully DuckDB 2.0 and Polars 2.2 degrade as memory tightens from 6 GB down to 1 GB with OS swap disabled, and identify the point at which each engine is OOM-killed.
2. **Compare memory efficiency and runtime trade-offs**: Measure peak resident memory (RSS) and wall-clock execution time across two foundational analytical patterns—a high-cardinality **group-by aggregation** and a **100M-row join + aggregation**.
3. **Quantify disk spilling behavior**: Inspect how much temporary data each engine writes to disk when forced out-of-core, and observe how spilling affects query latency.
4. **Provide a reproducible harness**: Package the datasets, queries, container constraints, spill instrumentation, and plotting scripts so results can be reproduced and compared across machines and library versions.

## Datasets & Workloads

The benchmark uses real-world **NYC Yellow Taxi Trip** data (January–October 2024, ~33.9M rows across 10 Parquet files, ~570 MB on disk) and a derived 100M-row split dataset (~2.5 GB on disk):

| Workload | Input Data | Query Description | Scripts |
| :--- | :--- | :--- | :--- |
| **Group-by** | `yellow_tripdata_2024-{01..10}.parquet` (~33.9M rows) | Group by `PULocationID`, `DOLocationID`, and hourly truncated `tpep_pickup_datetime`; compute trip count and mean `fare_amount`. | `duckdb_groupby.py`, `polars_groupby.py` |
| **Join** | `rides.parquet` (~100M rows, ~1.6 GB) & `payments.parquet` (~100M rows, ~881 MB) | Inner join on synthetic `trip_id`, then group by `PULocationID` and compute mean `tip_amount`. | `duckdb_join.py`, `polars_join.py` |

`make_trip_tables.py` generates the join tables by concatenating the 10 monthly Parquet files 3× (~100M rows), assigning a sequential `trip_id`, and splitting payment columns (`fare_amount`, `tip_amount`, `tolls_amount`, `total_amount`, `payment_type`) into `payments.parquet` and the remaining ride attributes into `rides.parquet`.

## Methodology

- **Containerized Environment**: All benchmarks run inside the `ooc-bench` Docker image (`python:3.15-slim` with `duckdb==2.0.0`, `polars==2.2.0`, `pyarrow`, and GNU `time`).
- **Hard Memory & CPU Limits**: `run.sh` and `spill.sh` invoke Docker with `--memory <limit> --memory-swap <limit> --cpus 8`. Setting `--memory-swap` equal to `--memory` disables swap inside the container, so any process exceeding the limit is immediately OOM-killed (`SIGKILL` / signal 9 / exit code 137) rather than silently paging to swap.
- **Filesystem Isolation**: `data/` and the repository scripts are mounted read-only (`/data:ro`, `/scripts:ro`), while `/work` is a fresh container-local writable volume for spill files so no temporary state persists between runs.
- **Timing & Peak Memory**: `run.sh` runs each query 3 times per memory limit wrapped in `/usr/bin/time -f "TIME %e %M"`, recording elapsed wall-clock time (seconds) and maximum resident set size (reported in KB by GNU `time` and converted to MB). The plotting scripts aggregate the median of completed runs.
- **Spill Measurement**: `spill.sh` runs a query once via `measure_spill.py` with `POLARS_OOC_LOG_METRICS=1`:
  - **DuckDB**: `measure_spill.py` polls DuckDB's `.tmp` spill directory every 10 ms and reports its peak size in MB.
  - **Polars**: `spill.sh` parses `written=<MB>` entries from Polars' `POLARS_OOC_LOG_METRICS` output and sums the total MB spilled.

## Repository Structure

```text
duckdb-vs-polars-larger-than-ram/
├── Dockerfile            # Python 3.15-slim with duckdb 2.0.0, polars 2.2.0, pyarrow, GNU time
├── pyproject.toml        # Local Python dependencies for table generation and plotting
├── download_data.sh      # Downloads NYC taxi trips, Jan to Oct 2024 (~33.9M rows)
├── make_trip_tables.py   # Builds the ~100M-row rides.parquet and payments.parquet tables
├── duckdb_groupby.py     # Group-by aggregation in DuckDB
├── polars_groupby.py     # Group-by aggregation in Polars (lazy scan + collect)
├── duckdb_join.py        # 100M-row join + group-by in DuckDB
├── polars_join.py        # 100M-row join + group-by in Polars (lazy scan + collect)
├── run.sh                # Runs one script 3 times under a Docker memory limit
├── spill.sh              # Runs one script once and prints how much it spilled to disk
├── measure_spill.py      # Watches DuckDB's .tmp spill folder while a script runs
├── scripts/              # Chart generation scripts (matplotlib + numpy)
│   ├── plot_groupby_memory.py
│   └── plot_join.py
├── results/              # Saved benchmark logs from run.sh (groupby.txt, join.txt)
└── images/               # Generated PNG comparison charts
```

## Setup

Install Docker, then download the data and build the join tables (about 2.3–3.0 GB on disk):

```bash
./download_data.sh
pip install polars==2.2.0
python make_trip_tables.py
docker build -t ooc-bench .
```

> **Note:** If you use `uv`, a `pyproject.toml` and `uv.lock` are also provided for the local host environment (data prep and chart plotting).

## Run

### Single Benchmark

Pass a Docker memory limit (e.g. `6g`, `2560m`, `2g`, `1536m`, `1g`) and a query script to `run.sh`:

```bash
./run.sh 2g polars_join.py
./run.sh 2g duckdb_join.py
```

Example output:

```text
2g polars_join.py run 1: killed
2g duckdb_join.py run 1: 4.30 s, 1862 MB
```

### Full Sweep & Charts

To repeat the article's charts, run every script at each limit the article uses, then plot the saved results:

```bash
mkdir -p results
for mem in 6g 4g 3g 2560m 2g 1536m 1g; do
  for query in groupby join; do
    for tool in duckdb polars; do
      ./run.sh "$mem" "${tool}_${query}.py" | tee -a "results/${query}.txt"
    done
  done
done
pip install matplotlib numpy
python scripts/plot_groupby_memory.py
python scripts/plot_join.py
```

This generates four charts under `images/`:
- `images/groupby-memory-fits.png` — Group-by peak memory with ample RAM (6 GB, 4 GB)
- `images/groupby-memory-tight.png` — Group-by peak memory under tight RAM (1.5 GB, 1 GB)
- `images/join-memory-tight.png` — Join peak memory under tight RAM (2.5 GB, 2 GB)
- `images/join-time-tight.png` — Join execution time under tight RAM (3 GB, 2.5 GB, 2 GB)

### Measuring Disk Spill

To see how much a query spills to disk, use `spill.sh` with the same arguments:

```bash
./spill.sh 3g duckdb_join.py
./spill.sh 3g polars_join.py
```

Example output:

```text
3g duckdb_join.py: spilled 953 MB
3g polars_join.py: spilled 363 MB
```

DuckDB's number is the peak size of its `.tmp` folder. Polars' number is the total it reports through `POLARS_OOC_LOG_METRICS`.

## Recorded Results

Summary of medians (across 3 runs) from the saved logs in `results/groupby.txt` and `results/join.txt`:

### Group-by (`results/groupby.txt`)

| Memory Limit | DuckDB 2.0 (Time / Peak RSS) | Polars 2.2 (Time / Peak RSS) |
| :--- | :--- | :--- |
| **6 GB** (`6g`) | 0.48 s / 1,607 MB | 0.72 s / 2,398 MB |
| **4 GB** (`4g`) | 0.48 s / 1,591 MB | 0.74 s / 2,370 MB |
| **3 GB** (`3g`) | 0.50 s / 1,594 MB | 0.85 s / 2,322 MB |
| **2.5 GB** (`2560m`) | 0.48 s / 1,473 MB | 0.93 s / 1,997 MB |
| **2 GB** (`2g`) | 0.48 s / 1,468 MB | 0.74 s / 1,563 MB |
| **1.5 GB** (`1536m`) | 0.50 s / 1,123 MB | 0.95 s / 1,221 MB |
| **1 GB** (`1g`) | 0.54 s / 908 MB | 1.76 s / 919 MB |

### Join (`results/join.txt`)

| Memory Limit | DuckDB 2.0 (Time / Peak RSS) | Polars 2.2 (Time / Peak RSS) |
| :--- | :--- | :--- |
| **6 GB** (`6g`) | 1.42 s / 3,834 MB | 2.08 s / 4,136 MB |
| **4 GB** (`4g`) | 2.09 s / 3,325 MB | 2.28 s / 3,678 MB |
| **3 GB** (`3g`) | 4.08 s / 2,642 MB | 1.99 s / 2,780 MB |
| **2.5 GB** (`2560m`) | 6.21 s / 2,231 MB | 3.29 s / 2,282 MB |
| **2 GB** (`2g`) | 7.05 s / 1,872 MB | 2.60 s / 1,980 MB |
| **1.5 GB** (`1536m`) | killed (OOM) | 4.05 s / 1,381 MB |
| **1 GB** (`1g`) | killed (OOM) | 5.97 s / 989 MB |

## Notes & Caveats

- `run.sh` sets `--memory-swap` equal to `--memory`, so a process that runs out of memory is killed rather than swapping.
- Execution times, memory footprints, and OOM thresholds vary across platforms, kernels, CPU counts, and Docker storage drivers—especially on macOS, where Docker reads mounted data through a virtualized file share and VM memory accounting can differ from native Linux.
- When running the full sweep repeatedly, clear or rotate `results/*.txt` beforehand since the loop appends with `tee -a`.
