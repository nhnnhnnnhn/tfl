# QWEN.md — TfL Data Pipeline

## Project Overview

This is a portfolio-quality end-to-end data pipeline that fetches live data from the [TfL Unified API](https://api.tfl.gov.uk), loads it into Snowflake, transforms it with dbt, orchestrates everything with Apache Airflow, and visualises it in Power BI.

**Architecture:** TfL API → Python Ingestion → Snowflake (RAW) → dbt (STAGING → MARTS) → Power BI

### Tech Stack

| Layer | Technology |
|---|---|
| Ingestion | Python 3.11 · httpx · snowflake-connector-python |
| Warehouse | Snowflake (RAW + STAGING schemas) |
| Transform | dbt 1.11 (dbt-snowflake) |
| Orchestration | Apache Airflow 2.10 (Docker · LocalExecutor) |
| Visualisation | Power BI |
| CI/CD | GitHub Actions → SSH deploy via Tailscale |
| Linting | Ruff |

---

## Running the Service

### Prerequisites

Copy `.env.example` to `.env` and fill in values:

```bash
cp .env.example .env
```

Required env vars: `TFL_APP_KEY`, `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA`, `SNOWFLAKE_ROLE`.

Optional: `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` (for Airflow DAG notifications), `LOG_LEVEL` (default: `INFO`).

### Standalone Ingestion (no Docker)

```bash
pip install -r requirements.txt

python src/main.py line-status
python src/main.py line-status --modes "tube,elizabeth-line"
python src/main.py arrivals --stop 940GZZLUOXC
python src/main.py arrivals --stop 940GZZLUOXC --stop 490000173RA
```

### dbt Commands

All dbt commands run from inside `tfl_staging/`:

```bash
cd tfl_staging

dbt debug            # verify connection
dbt run              # build all models
dbt test             # run all schema tests
dbt run -s staging   # run only staging layer
dbt run -s marts     # run only marts layer
dbt test -s marts    # run only mart tests
dbt seed             # load stations.csv seed into Snowflake
dbt snapshot         # run all snapshots
dbt run --full-refresh -s mart_line_consistency  # one-time full refresh
```

### Docker (Full Stack with Airflow)

```bash
# First-time setup
docker compose build
docker compose up -d postgres
docker compose up airflow-init

# Start Airflow
docker compose up -d airflow-webserver airflow-scheduler

# Airflow UI: http://localhost:8080
# Credentials: admin / value of AIRFLOW_ADMIN_PASSWORD in .env
```

### Linting

```bash
pip install ruff
ruff check src/ dags/
```

---

## Project Structure

```
tfl/
├── src/                        # Ingestion layer
│   ├── main.py                 # CLI entrypoint (argparse subcommands)
│   ├── config.py               # Env var loading + validation (frozen dataclasses)
│   ├── tfl_client.py           # httpx client for TfL API (retries=3)
│   ├── snowflake_loader.py     # INSERT with PARSE_JSON, batches of 100 rows
│   ├── notifications.py        # Telegram on_success/on_failure callbacks
│   ├── extractors/             # One file per TfL endpoint → raw list[dict]
│   └── transformers/           # One file per dataset → flat row dicts + metadata columns
├── tfl_staging/                # dbt project
│   ├── models/staging/         # Incremental tables (stg_tfl_arrivals, stg_tfl_line_status)
│   ├── models/marts/           # 5 incrementals + 3 views
│   ├── snapshots/              # SCD Type 2 (snap_tfl_line_status)
│   ├── seeds/                  # stations.csv reference data
│   ├── macros/                 # Custom dbt macros
│   ├── tests/                  # Custom dbt tests
│   └── dbt_project.yml
├── dags/                       # Airflow DAG definitions
│   └── tfl_dag.py              # Two DAGs: tfl_ingest (15min) + tfl_transform (hourly)
├── sql/                        # DDL scripts for Snowflake raw tables
│   └── ddl_raw_tables.sql
├── scripts/                    # Utility scripts
│   ├── entrypoint.sh           # Docker entrypoint — generates dbt profiles.yml
│   └── fetch_stations.py       # Station data fetcher
├── .github/workflows/          # CI/CD pipeline
├── Dockerfile                  # Airflow 2.10.5 base + dbt-snowflake + requirements
├── docker-compose.yml          # Airflow webserver, scheduler, postgres
├── requirements.txt            # Python deps: httpx, snowflake-connector-python, tenacity
└── pyproject.toml              # Ruff config (line-length=100, select E/F/W/I, ignore E402)
```

---

## Orchestration — Two Airflow DAGs

### `tfl_ingest` (every 15 minutes)

```
ingest_line_status ──┐
                     ├──► dbt_refresh_staging ──► dbt_snapshot
ingest_arrivals    ──┘    (stg_tfl_arrivals +      (snap_tfl_line_status)
                           stg_tfl_line_status)
```

Fetches TfL API into RAW tables, incrementally merges both staging tables, then runs the SCD Type 2 snapshot. View-based marts (`mart_current_line_status`, `mart_station_disruption`, `mart_incoming_trains`) refresh automatically.

### `tfl_transform` (every hour)

```
dbt_run ──► dbt_test
(-s marts)  (-s marts)
```

Incrementally rebuilds the five historical mart tables, then runs schema tests scoped to marts only.

---

## dbt Layer Details

### Staging (incremental tables)

| Model | Unique Key | Strategy |
|---|---|---|
| `stg_tfl_arrivals` | `prediction_id` | De-duplicates via `ROW_NUMBER()` keeping latest `ingestion_timestamp` |
| `stg_tfl_line_status` | `(line_id, ingestion_timestamp, status_severity)` | Pass-through merge |

### Marts

| Model | Grain | Type | Notes |
|---|---|---|---|
| `mart_current_line_status` | line_id | view | Most recent snapshot only |
| `mart_incoming_trains` | (naptan_id, prediction_id) | view | Last 30 min |
| `mart_station_disruption` | naptan_id | view | Joins stations seed + current status |
| `mart_line_disruptions` | line × ingestion run | incremental | `is_disrupted` flag |
| `mart_line_reliability` | (line_id, load_date) | incremental | reliability_score, worst_severity |
| `mart_arrivals_by_station` | (naptan_id, load_date, hour_of_day) | incremental | Peak period tagging |
| `mart_arrivals_by_line` | (line_id, load_date, hour_of_day) | incremental | stddev_wait_mins for consistency |
| `mart_line_consistency` | (line_id, load_date) | incremental | consistency_score, bunching_ratio |

### Snapshot

| Snapshot | Strategy | Tracks |
|---|---|---|
| `snap_tfl_line_status` | `check` on severity + description + reason | SCD Type 2 history of line status changes |

---

## Key Conventions

- **`raw_payload` column**: Every RAW table stores the full source JSON as VARIANT. Transformers pass raw `dict` — never call `json.dumps`. The loader wraps it with `PARSE_JSON()` automatically.
- **Metadata columns**: `ingestion_timestamp` (UTC datetime), `load_date` (`.date()`), `source_endpoint` (API path string), `raw_payload` must be on every row dict.
- **TfL auth**: `app_key` query parameter only.
- **Table name in `insert_rows`**: Pass unqualified name; the loader prepends the configured schema.
- **dbt schema split**: Ingestion writes to `RAW`. dbt reads from `RAW` and writes to `STAGING`.
- **Incremental filter pattern**: Staging models use `where ingestion_timestamp > (select max(...) from {{ this }})`. Mart incrementals use `where load_date >= dateadd('day', -1, max(load_date))`.
- **NULL-safe aggregation**: Use `coalesce(stddev_col, 0)` before feeding into `div0()` — `div0` handles zero but not NULL divisors.
- **`dbt test -s marts`**: Transform DAG scopes tests to marts only to avoid expensive staging table scans.

---

## CI/CD

Every push and PR to `main` runs:
1. **lint** — `ruff check src/ dags/`
2. **docker-build** — builds the image (no push)

On merge to `main`, a **deploy** job SSHs into the server via Tailscale and runs `git pull && docker compose up --build -d`.

---

## Snowflake Setup (One-Time)

```bash
snowsql -a <account> -u <user> -f sql/ddl_raw_tables.sql
```

```sql
USE DATABASE TFL_DB;
CREATE SCHEMA IF NOT EXISTS STAGING;
GRANT ALL ON SCHEMA STAGING TO ROLE SYSADMIN;

ALTER TABLE RAW.raw_tfl_arrivals CLUSTER BY (ingestion_timestamp);
ALTER TABLE RAW.raw_tfl_line_status CLUSTER BY (ingestion_timestamp);
ALTER WAREHOUSE COMPUTE_WH SET AUTO_SUSPEND = 60;
```
