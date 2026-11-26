# DuckDB 2 vs Polars 2 — Real-World Tests

Side-by-side scripts comparing **Polars 2** and **DuckDB 2** across common data engineering workflows: local CSV ingestion and aggregation, PostgreSQL reads/writes, and S3-compatible (RustFS) Parquet reads/writes.

## Environment & Stack

- **Python**: `>=3.15` (managed with [`uv`](https://docs.astral.sh/uv/))
- **Engines**: Polars `2.2.0`, DuckDB `2.0.1`
- **Supporting libraries**: `pyarrow`, `adbc-driver-postgresql`, `psycopg[binary]`, `sqlalchemy`, `boto3`, `s3fs`, `python-dotenv`, `numpy`
- **Services**:
  - **PostgreSQL** (`127.0.0.1:5432`, database `pocdb`)
  - **RustFS** (local S3-compatible object store: S3 API at `http://localhost:9000`, web console at `http://localhost:9001/rustfs/console/`)

## Setup

1. Install dependencies:
   ```bash
   uv sync
   ```

2. Configure `.env` in the project root (ignored by git):
   ```dotenv
   PGHOST=127.0.0.1
   PGPORT=5432
   PGDATABASE=pocdb
   PGUSER=pocuser
   PGPASSWORD=

   # Optional — defaults to rustfsadmin / rustfsadmin
   RUSTFS_ACCESS_KEY=rustfsadmin
   RUSTFS_SECRET_KEY=rustfsadmin
   ```

3. Generate synthetic sales data (`data/sales_data.csv`, 1,000,000 rows by default):
   ```bash
   uv run generate_sales_data_qwen.py
   ```

## Project Structure

### Data Generation & Database Loading
| File | Description |
| --- | --- |
| `generate_sales_data_qwen.py` | Generates synthetic sales CSV (`data/sales_data.csv`, default 1M rows) using Polars, PyArrow streaming CSV writer, and NumPy. |
| `generate_sales_data_grok.py` | Alternative synthetic sales CSV generator using PyArrow compute + Polars (no NumPy/Pandas). |
| `generate_sales_data_qwen_v2.py` | 100M-row batched synthetic sales generator (`data/sales_data_100m.csv`). |
| `load_data_pg.sql` | Reference SQL DDL and `COPY` script for `public.sales_data_100m`. |
| `load_data_pg.py` | Streams `data/sales_data_100m.csv` into PostgreSQL via `psycopg` `COPY FROM STDIN` using `.env` settings. |

### Benchmark Scripts
| Workload | Polars | DuckDB |
| --- | --- | --- |
| Local CSV read + `SUM(product_id)` | `read_manipulate_local_data_pl.py` | `read_manipulate_local_data_duck.py` |
| Read PostgreSQL table (`public.sales_data`) | `read_pg_table.py` | `read_pg_duckdb.py` |
| Write PostgreSQL table (1M rows) | `write_pg_pl.py` | `write_pg_duckdb.py` |
| Read Parquet from S3 / RustFS | `read_parquet_s3_pl.py` | `read_parquet_s3_duck.py` |
| Stream CSV to Parquet on S3 / RustFS | `write_parquet_s3_pl.py` | `write_parquet_s3_duck.py` |

Run any benchmark with `uv run <script.py>`.

## Observed Differences: Polars vs. DuckDB

### Timing Comparison (Local Machine)

Single-run timings captured on this environment (Polars `2.2.0` vs DuckDB `2.0.1`, local PostgreSQL `18.6`, local RustFS):

| Workload | Dataset | Polars 2.2.0 | DuckDB 2.0.1 | Faster |
| --- | --- | ---: | ---: | --- |
| Local CSV read + `SUM(product_id)` | 1,000,000 rows (`data/sales_data.csv`) | **0.093s** (read 0.092s, sum 0.0008s) | 0.210s\* (read 0.204s, sum 0.0058s) | Polars (~2.3×) |
| Read PostgreSQL table | 1,000,000 rows (`public.sales_data`) | 0.792s (ADBC) | **0.248s** (`postgres` ext + `.pl()`) | DuckDB (~3.2×) |
| Read Parquet from S3 (RustFS) | 125,000 rows (VPC flow logs) | **0.090s** | 0.501s | Polars (~5.6×) |
| Write CSV → Parquet on S3 (RustFS) | 1,000,000 rows (ZSTD lvl 3, 100k RG) | **0.561s** (streaming) | 0.710s (`COPY ... TO`) | Polars (~1.3×) |

*\*Note: `read_manipulate_local_data_duck.py` currently formats `.fetchone()` tuples directly without `[0]`; the timing above was measured with the same SQL unpacking `[0]`.*  
*PostgreSQL write scripts (`write_pg_pl.py` / `write_pg_duckdb.py`) are included for comparison but were not re-executed here to avoid modifying existing tables.*

### Architectural & API Differences Observed

1. **API Paradigm**
   - **Polars** uses a Python DataFrame / LazyFrame expression API (`pl.scan_csv`, `pl.scan_parquet`, `.sink_parquet(..., engine="streaming")`, `pl.read_database_uri`, `.write_database`).
   - **DuckDB** uses embedded SQL (`read_csv`, `read_parquet`, `CREATE TABLE ... AS`, `COPY ... TO`, `ATTACH`) and hands results off to Polars via `.pl()` when a DataFrame is needed.

2. **PostgreSQL Integration**
   - **Polars** relies on `adbc-driver-postgresql` (`engine="adbc"`). It is straightforward to call with a URI, though PostgreSQL `numeric` columns surfaced as Arrow opaque extension types (`ext[arrow.opaque]`) in Polars, and ADBC's DB-API `execute()` is oriented around query result sets rather than raw DDL or `COPY FROM STDIN` (which required `psycopg` in `load_data_pg.py`).
   - **DuckDB** attaches PostgreSQL directly via its `postgres` extension (`ATTACH '...' AS pg (TYPE postgres, READ_ONLY)`), which was ~3.2× faster than Polars + ADBC when reading 1M rows from `public.sales_data` and even included materialization to a Polars DataFrame (`.pl()`).

3. **S3 / RustFS Configuration & Performance**
   - **Polars** configures custom S3 endpoints through `storage_options` (`aws_endpoint_url` including `http://`, `aws_allow_http="true"`, `aws_virtual_hosted_style_request="false"`, `aws_access_key_id`, `aws_secret_access_key`). Passing `CredentialProviderAWS(profile_name="default")` overrides local credentials with `~/.aws/credentials` and causes `InvalidAccessKeyId` against RustFS.
   - **DuckDB** uses the `httpfs` and `aws` extensions with SQL `CREATE OR REPLACE SECRET ... (TYPE s3, PROVIDER config, ENDPOINT 'localhost:9000', USE_SSL false, URL_STYLE 'path', ...)` (note `ENDPOINT` omits the `http://` scheme).
   - Polars was notably faster reading the multi-file Parquet prefix from RustFS (`0.090s` vs `0.501s`) and slightly faster streaming CSV to Parquet on RustFS (`0.561s` vs `0.710s`).

4. **Local File Ingestion & Streaming**
   - **Polars**'s native CSV reader (`pl.read_csv`) and in-memory column sum were ~2.3× faster than loading into an in-memory DuckDB table and querying it (`0.093s` vs `0.210s`).
   - Both engines support streaming CSV-to-Parquet directly to object storage without materializing the full dataset in memory (`sink_parquet(..., engine="streaming")` in Polars; `COPY (SELECT * FROM read_csv(...)) TO 's3://...'` in DuckDB).

5. **Python Typing Ergonomics**
   - DuckDB's `.fetchone()` returns `tuple | None`, so static type checkers require checking for `None` before indexing `[0]` (as seen in `write_pg_duckdb.py` and `write_parquet_s3_duck.py`).
   - Polars scalar aggregations such as `.select(pl.len()).collect().item()` return the scalar directly without tuple unpacking.
