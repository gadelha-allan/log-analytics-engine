# Log Analytics Engine

[![CI](https://github.com/gadelha-allan/log-analytics-engine/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/gadelha-allan/log-analytics-engine/actions/workflows/ci.yml)
[![Coverage](https://codecov.io/gh/gadelha-allan/log-analytics-engine/branch/main/graph/badge.svg)](https://codecov.io/gh/gadelha-allan/log-analytics-engine)
[![Python 3.10 | 3.11 | 3.12](https://img.shields.io/badge/python-3.10%20%7C%203.11%20%7C%203.12-blue)](pyproject.toml)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

[Português (Brasil)](README.pt-BR.md)

Parses HTTP access logs with Polars and writes date-partitioned Parquet. Rejected records go to quarantine with their original lines and rejection reasons. DuckDB runs the SQL queries, and dbt builds the Gold models used by the Streamlit dashboard.

## Architecture

```mermaid
flowchart LR
    A[server.log] -->|lazy scan| B[Regex parsing]
    B --> C[Type and enrich]
    C --> D{Quality rules}
    D -->|valid| E[(Date-partitioned Parquet)]
    D -->|invalid| F[(Quarantine Parquet)]
    E --> G[DuckDB analytical SQL]
    E --> H[dbt staging and Gold marts]
    H --> I[Streamlit dashboard]
```

`generator.py` creates synthetic logs. `processor.py` parses and validates them, then writes the lake and quarantine. dbt builds the Gold tables, while [`sql/`](sql/README.md) contains the DuckDB queries.

## Results

Five million synthetic requests, median of three runs on a [GitHub Actions runner](https://github.com/gadelha-allan/log-analytics-engine/actions/runs/49800046537) (`ubuntu-latest`, Python 3.12, Polars 1.37.1):

| Metric | Value |
|---|---|
| Throughput | 424,313 rows/s |
| Processing time | 11.8 s |
| Raw log → Parquet lake | 440.0 MB → 191.3 MB (56.5% smaller) |
| Peak memory | 2.0 GB |

The time covers parsing, quality rules, partitioned writes, and reading every Parquet back before publication. It excludes log generation. The lake keeps each original line in `raw` for auditing, and that column takes more than half of the Parquet size.

Reproduce it with:

```bash
python -m src.benchmark --lines 5000000 --runs 3
```

Five million rows need about 2.5 GB of free memory; use `--lines 500000` on smaller machines. The benchmark works in a temporary directory, does not touch `data/`, and prints the same metrics. The [Benchmark workflow](.github/workflows/benchmark.yml) runs it on pull requests that change the pipeline. Results vary by environment, including between runners of the same type.

## Project layout

```text
log-analytics-engine/
├── src/                  # Pipeline, generator, query runner, and dashboard
├── dbt/                  # dbt staging, Gold dimensions, facts, and marts
├── sql/                  # Versioned DuckDB analytical queries
├── docs/                 # Data model, execution-plan notes, and images
├── tests/                # Unit, integration, and SQL tests
├── README.md             # Primary documentation (English)
├── README.pt-BR.md       # Portuguese documentation
├── LICENSE               # MIT license
└── data/                 # Locally generated raw, lake, and quarantine data
```

## Stack

| Technology | Role |
|---|---|
| Python 3.10+ | Pipeline and application runtime |
| Polars | Lazy, vectorized parsing and transformation |
| Apache Parquet / PyArrow | Compressed columnar storage and partitioning |
| DuckDB | In-process analytical SQL over Parquet |
| fsspec / s3fs | S3 and MinIO storage |
| dbt + dbt-duckdb | Medallion modeling, star schema, data tests, and documentation |
| Streamlit / Plotly | Interactive dashboard |
| pytest, Ruff, Black, MyPy | Tests and code quality |
| Docker / Compose | Reproducible runtime |

## Quick start

```bash
git clone https://github.com/gadelha-allan/log-analytics-engine.git
cd log-analytics-engine
python -m venv venv
source venv/bin/activate  # Windows: venv\Scripts\activate
pip install -r requirements.txt
python -m src.main --generate --lines 10000
```

With `--generate`, the default is five million lines when the input file does not exist. For containers, run `docker compose up --build`; the dashboard is exposed at `http://localhost:8501`. The container generates five million lines by default, which needs about 2.5 GB of memory; on smaller machines, first run `docker compose run --rm log-engine python -m src.main --generate --lines 100000`, then `docker compose up --no-deps dashboard`.

## Command-line interface

```bash
python -m src.main [OPTIONS]
```

| Option | Default | Description |
|---|---|---|
| `--raw` | `data/raw/server.log` | Input log path |
| `--output` | `data/processed/logs_lake` | Partitioned Parquet output |
| `--quarantine` | `data/processed/quarantine` | Rejected-record output |
| `--generate` | `False` | Generate input when it does not exist |
| `--lines` | `5_000_000` | Number of synthetic lines to generate |
| `--full-refresh` | `False` | Authorize replacing published data with a complete rebuild |

The first run needs no flag when the lake and quarantine are absent or contain no files. Once either destination has files, rebuilding requires `--full-refresh`; without it, the CLI exits with an error and preserves both published outputs.

Use a complete input file for each rebuild. Records absent from it disappear from the published dataset, including old partitions and rejected records. A one-day file replaces the whole dataset; there is no incremental update or append. Repeating the same input with the flag produces the same records and counts. Duplicates already present in the input remain separate records.

```bash
# First publication, using an existing input file
python -m src.main --raw data/raw/server.log

# Complete rebuild after updating that file with the entire desired dataset
python -m src.main --raw data/raw/server.log --full-refresh
```

The lake and quarantine are prepared in temporary directories beside their destinations. Every Parquet is read back in batches to check its schema and row count before replacement. Parsing, writing, or validation failures preserve published files and remove the temporary directories. The two destinations must be separate directories, with neither nested inside the other.

During publication, previous directories are moved to sibling backups. Both prepared outputs are installed from the same run, including an empty quarantine when no lines are rejected. A publication failure restores the previous directories; backups are removed after both replacements succeed or recovery completes. If recovery fails, the error reports the retained backup paths. Failure to delete a backup after publication is logged without undoing the new output. After a successful recovery, fix the cause and retry with the complete input and `--full-refresh`.

This mechanism supports local execution with one process at a time. Replacing multiple directories is not an atomic transaction for concurrent readers: they may observe missing directories or outputs from different runs during replacement. It does not recover automatically after a process kill or power loss.

Empty input is refused, including with `--full-refresh`. If every line is rejected, the run publishes all lines in quarantine and an empty lake with its schema in `_empty.parquet`; with `--full-refresh`, this replaces the previous dataset.

For Python callers, `process_logs()` and `run_pipeline()` return `lake_path`, `quarantine_path`, and `metrics`. Paths are strings with the published directories, or their URLs on object storage; the quarantine is empty when there are no rejections. The pipeline keeps only counts and the rejection breakdown in memory for its return value. The return value no longer contains DataFrames under `valid` or `quarantine`; read the published Parquets when you need records:

```python
import polars as pl

from src.main import run_pipeline

result = run_pipeline("data/raw/server.log", full_refresh=True)

valid = pl.scan_parquet(f"{result['lake_path']}/**/*.parquet")
errors = valid.filter(pl.col("is_error")).collect()

if result["metrics"]["quarantine_count"]:
    rejected = pl.read_parquet(f"{result['quarantine_path']}/quarantine.parquet")
```

`scan_parquet` loads only the filtered rows, so prefer it over `read_parquet` for a large lake. `quarantine.parquet` does not exist when nothing was rejected.

## S3 and MinIO

`--raw`, `--output`, and `--quarantine` also accept [fsspec](https://filesystem-spec.readthedocs.io/) URLs. S3 support is included and reads the standard AWS variables; set `AWS_ENDPOINT_URL` for MinIO or another compatible service:

```bash
export AWS_ENDPOINT_URL=http://localhost:9000  # omit for AWS S3
export AWS_ACCESS_KEY_ID=...
export AWS_SECRET_ACCESS_KEY=...

python -m src.main \
  --raw s3://logs/raw/server.log \
  --output s3://logs/silver/logs_lake \
  --quarantine s3://logs/silver/quarantine
```

Queries, dbt, and the dashboard read the same lake:

```bash
export LOG_ANALYTICS_SILVER_PATH='s3://logs/silver/logs_lake/**/*.parquet'
export LOG_ANALYTICS_QUARANTINE_PATH='s3://logs/silver/quarantine/*.parquet'

python -m src.query_lake --lake-path "$LOG_ANALYTICS_SILVER_PATH"
dbt build --project-dir dbt --profiles-dir dbt
streamlit run src/dashboard.py
```

The bucket must already exist, and the lake and quarantine must use separate prefixes inside it. The same `--full-refresh` rule applies. Outputs are prepared and validated in the system temporary directory (change it with `TMPDIR`), then uploaded. Published objects are first copied to a sibling `.<name>.backup-*` prefix and restored if the upload fails. As with local directories, use one writer at a time: readers may see a mix of old and new objects during replacement.

## Processed schema

| Column | Type | Description |
|---|---|---|
| `raw` | String | Original log line, excluding the line terminator |
| `ip` | String | Client IPv4 address |
| `date` | String | Original log timestamp |
| `method` | String | HTTP method |
| `endpoint` | String | Requested route |
| `status` | Int32 | HTTP status in the 100–599 range |
| `size` | Int64 | Response size in bytes |
| `dt_partition` | Date | Date-derived Parquet partition key |
| `is_error` | Boolean | `true` when `status >= 400` |

Quality failures are stored in `data/processed/quarantine/quarantine.parquet` with the original line in `raw`, the extracted fields (which may be null), and a `rejection_reason`: `regex_mismatch`, `invalid_status`, `negative_size`, or `invalid_date`. The original line is preserved without its line terminator, including spaces, commas, and quotes, even when parsing fails. Each input line appears exactly once in either the valid output or quarantine, so `total_input = valid_count + quarantine_count`. Tests read the quarantine Parquet and verify the original lines and their rejection reasons.

## SQL queries

The [`sql/`](sql/README.md) directory contains ten DuckDB queries for daily traffic, top endpoints, rankings, changes between dates, moving averages over seven observed dates, response-size percentiles, outliers, endpoint share, and status distribution.

Run all queries against an existing lake:

```bash
python -m src.query_lake
```

Run selected queries or another lake:

```bash
python -m src.query_lake --query 03_daily_change --query 05_response_size_percentiles
python -m src.query_lake --lake-path '/tmp/logs_lake/**/*.parquet'
```

Queries use `read_parquet(..., hive_partitioning = true)`, allowing filters on `dt_partition` to prune partitions. See [`docs/sql-performance.md`](docs/sql-performance.md) for `EXPLAIN` and `EXPLAIN ANALYZE` examples.

## Gold dimensional layer

The dbt project treats the Polars lake as Silver and materializes `gold.fact_requests`, `gold.dim_date`, `gold.dim_endpoint`, `gold.mart_daily_traffic`, and `gold.mart_endpoint_health` in DuckDB.

```bash
cp dbt/profiles.yml.example dbt/profiles.yml
dbt build --project-dir dbt --profiles-dir dbt
dbt docs generate --project-dir dbt --profiles-dir dbt
```

See [`docs/gold-star-schema.md`](docs/gold-star-schema.md) for grains, relationships, and the dimensional diagram.

## Dashboard

```bash
streamlit run src/dashboard.py
```

![Streamlit dashboard with KPIs, top endpoints, HTTP status distribution, daily traffic, and quarantine reasons](docs/images/dashboard.png)

After `dbt build`, the dashboard reads Gold marts for KPIs, endpoint health, and daily traffic; before that it reads the Silver Parquet lake. It also shows HTTP status distribution and quarantine statistics.

## Tests and quality checks

```bash
pip install -r requirements-dev.txt
pytest
python -m pytest tests/test_reprocessing.py -v
ruff check src/ tests/
black --check src/ tests/
mypy src/
```

Tests use temporary directories and do not write to project data. `tests/test_reprocessing.py` runs the CLI and reads the final lake and quarantine Parquets to verify repeated rebuilds, refusal without the flag, complete replacement, and consistent output after parsing, writing, validation, backup, and publication failures. It checks record values, rejection reasons, types, and counts, and retries each failed rebuild.

CI runs these checks on Python 3.10, 3.11, and 3.12, builds the Docker image, and runs `dbt build` on a freshly generated lake. A failing dbt model, data test, or warning fails the workflow.

## License

Distributed under the [MIT License](LICENSE).
