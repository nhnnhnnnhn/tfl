# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Running the service

All ingestion commands run from the repo root. `src/main.py` inserts `src/` into `sys.path` at startup.

```bash
# Install dependencies
pip install -r requirements.txt

# Ingest line status
python src/main.py line-status
python src/main.py line-status --modes "tube,elizabeth-line"

# Ingest arrivals (repeat --stop for multiple stops)
python src/main.py arrivals --stop 940GZZLUOXC
python src/main.py arrivals --stop 940GZZLUOXC --stop 490000173RA

# Increase log verbosity
LOG_LEVEL=DEBUG python src/main.py line-status
```

## dbt

dbt commands run from inside `tfl_staging/`. The profile `tfl_staging` must exist in `~/.dbt/profiles.yml` (generated automatically when running via Docker).

```bash
cd tfl_staging
dbt debug          # verify connection
dbt run            # build all models
dbt test           # run all schema tests
dbt run -s staging # run only staging layer
dbt run -s marts   # run only marts layer
dbt test -s marts  # run only mart tests (used in the transform DAG)
dbt seed           # load the stations.csv seed into Snowflake
dbt snapshot       # run all snapshots (snap_tfl_line_status)

# One-time / recovery full-refresh for a specific model
dbt run --full-refresh -s mart_line_consistency

# Snapshot does NOT support --full-refresh; to rebuild from scratch:
#   DROP TABLE STAGING.snap_tfl_line_status;  then re-run dbt snapshot


## Docker (full stack)

```bash
# First-time setup
docker compose build
docker compose up -d postgres
docker compose up airflow-init      # runs db upgrade + creates admin user, then exits

# Start the stack
docker compose up -d airflow-webserver airflow-scheduler

# Airflow UI: http://localhost:8080
# Credentials: admin / value of AIRFLOW_ADMIN_PASSWORD in .env
```

## Linting

```bash
pip install ruff
ruff check src/ dags/
```

CI runs this automatically on every push and PR.

## CI / CD

`.github/workflows/ci-cd.yml` runs two jobs on every push/PR to `main`:
1. **lint** — `ruff check src/ dags/`
2. **docker-build** — builds the image without pushing (verifies the Dockerfile is valid)

On push to `main` only, a third **deploy** job SSHs into the server (via Tailscale), runs `git pull` and `docker compose up --build -d`.

Required GitHub Secrets: `TS_OAUTH_CLIENT_ID`, `TS_OAUTH_SECRET`, `DEPLOY_HOST`, `DEPLOY_USER`, `DEPLOY_SSH_KEY`, `DEPLOY_PATH`.

## Environment

Copy `.env.example` → `.env` and fill in values. `config.py` calls `load_dotenv()` at import time and raises `EnvironmentError` with a clear message if any required variable is missing.

Required variables: `TFL_APP_KEY`, `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA`, `SNOWFLAKE_ROLE`.

Docker-only: `AIRFLOW_SECRET_KEY`, `AIRFLOW_ADMIN_PASSWORD`.

Optional: `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` — if set, Airflow DAG success/failure callbacks send a Telegram message.

## Snowflake setup (one-time)

```bash
snowsql -a <account> -u <user> -f sql/ddl_raw_tables.sql
```

Both raw tables are clustered by `ingestion_timestamp`. For tables that already exist:

```sql
ALTER TABLE RAW.raw_tfl_arrivals CLUSTER BY (ingestion_timestamp);
ALTER TABLE RAW.raw_tfl_line_status CLUSTER BY (ingestion_timestamp);
ALTER WAREHOUSE COMPUTE_WH SET AUTO_SUSPEND = 60;
```

Also create the dbt output schema if it doesn't exist:

```sql
USE DATABASE TFL_DB;
CREATE SCHEMA IF NOT EXISTS STAGING;
GRANT ALL ON SCHEMA STAGING TO ROLE SYSADMIN;
```

## Architecture

**Full pipeline:** TfL API → RAW → STAGING → MARTS → Power BI

```
extractor → transformer → loader     (Python, writes to RAW schema)
                    ↓
              dbt staging             (incremental tables in STAGING schema)
                    ↓
              dbt marts               (incremental tables in STAGING schema, for BI)
```

### Orchestration — two DAGs

`dags/tfl_dag.py` defines **two DAGs** with different schedules:

**`tfl_ingest` (every 15 minutes)**
```
ingest_line_status ──┐
                     ├──► dbt_refresh_staging ──► dbt_snapshot
ingest_arrivals    ──┘    (stg_tfl_arrivals +      (snap_tfl_line_status)
                           stg_tfl_line_status)
```
Fetches TfL API into RAW, incrementally merges both staging tables, then runs the SCD Type 2 snapshot. The three view-based marts (`mart_current_line_status`, `mart_station_disruption`, `mart_incoming_trains`) refresh automatically since they're views on the staging tables.

**`tfl_transform` (every hour)**
```
dbt_run ──► dbt_test
(-s marts)  (-s marts)
```
Incrementally rebuilds the five historical mart tables, then runs schema tests scoped to marts only.

### Ingestion layer (`src/`)

- **`tfl_client.py` — `TflClient`**: httpx client. Injects `app_key` into every request. `HTTPTransport(retries=3)`. Context manager.
- **`extractors/`**: One file per TfL endpoint. Each `fetch_*` returns the raw `list[dict]` unchanged.
- **`transformers/`**: One file per dataset. Each `transform_*` returns flat row dicts with four mandatory metadata columns: `ingestion_timestamp`, `load_date`, `source_endpoint`, `raw_payload`. Pass `dict`/`list` values as-is — never call `json.dumps` in transformers.
- **`snowflake_loader.py` — `SnowflakeLoader`**: Detects `dict`/`list` column values and uses `PARSE_JSON(%s)` in `INSERT INTO … SELECT UNION ALL` form. Batches 100 rows per statement to avoid Snowflake's ~1 MB SQL limit.
- **`notifications.py`**: Telegram `on_success` / `on_failure` callbacks for Airflow DAGs. Silently no-ops if credentials are missing.
- **`config.py`**: Frozen dataclasses loaded from env vars. Import-time `load_dotenv()`.

### dbt layer (`tfl_staging/`)

**Sources**: `TFL_DB.RAW` — the two tables written by the ingestion service.

**Staging** (`models/staging/`, both materialized as incremental tables):
- `stg_tfl_arrivals` — de-duplicates by `prediction_id` keeping latest `ingestion_timestamp` via `ROW_NUMBER()`. Unique key: `prediction_id`.
- `stg_tfl_line_status` — pass-through incremental merge. Unique key: `(line_id, ingestion_timestamp, status_severity)`.

**Marts** (`models/marts/`, all incremental):

| Model | Grain | Materialization | Notes |
|-------|-------|-----------------|-------|
| `mart_line_disruptions` | line × ingestion run | incremental | `is_disrupted` flag |
| `mart_line_reliability` | (line_id, load_date) | incremental | reliability_score, worst_severity |
| `mart_arrivals_by_station` | (naptan_id, load_date, hour_of_day) | incremental | peak period tagging |
| `mart_arrivals_by_line` | (line_id, load_date, hour_of_day) | incremental | stddev_wait_mins for consistency |
| `mart_line_consistency` | (line_id, load_date) | incremental | consistency_score, bunching_ratio |
| `mart_current_line_status` | line_id | **view** | Most recent snapshot only |
| `mart_incoming_trains` | (naptan_id, prediction_id) | **view** | Last 30 min, for real-time board |
| `mart_station_disruption` | naptan_id | **view** | Joins stations seed + current status |

**Seed**: `seeds/stations.csv` — static station reference (naptan_id, name, lat/lon, fare_zone, lines). Run `dbt seed` once after first setup or when the CSV changes.

**Snapshot** (`snapshots/snap_tfl_line_status.sql`): SCD Type 2 history of line status changes. Uses `check` strategy — only creates a new record when `status_severity`, `status_severity_description`, or `reason` actually changes (not on every 15-minute ingest). Multiple concurrent disruptions on the same line are collapsed to the worst (lowest) severity via `QUALIFY`. Output columns: all staging columns + `dbt_valid_from`, `dbt_valid_to` (NULL = currently active), `dbt_scd_id`, `dbt_updated_at`. Run `dbt snapshot` once manually to initialise the table before the DAG takes over.

### Docker (`Dockerfile`, `docker-compose.yml`, `scripts/`)

- Single image based on `apache/airflow:2.10.5` with `dbt-snowflake==1.11.8` + `requirements.txt`.
- `scripts/entrypoint.sh` generates `~/.dbt/profiles.yml` from env vars at container startup, then `exec`s the Airflow process.
- `DBT_PROFILES_DIR=/opt/airflow/.dbt` is set in the compose environment.
- `src/`, `tfl_staging/`, and `dags/` are bind-mounted read-only — code changes don't require a rebuild (only dependency changes do).

## Key conventions

- **`raw_payload` column**: Every RAW table stores the full source JSON as VARIANT. Transformers pass the raw `dict` — never call `json.dumps` in transformers. The loader wraps it with `PARSE_JSON()` automatically.
- **Metadata columns**: `ingestion_timestamp` (UTC `datetime`), `load_date` (`.date()`), `source_endpoint` (API path string), `raw_payload` must be on every row dict. Transformers own this, not the loader.
- **TfL auth**: `app_key` query parameter only. `app_id` is no longer used.
- **Table name in `insert_rows`**: Pass unqualified name (e.g. `"raw_tfl_line_status"`); the loader prepends the configured schema.
- **dbt schema split**: Ingestion writes to `RAW`. dbt reads from `RAW` and writes to `STAGING` (hardcoded in `scripts/entrypoint.sh`).
- **Incremental filter pattern**: Both staging models use `where ingestion_timestamp > (select max(ingestion_timestamp) from {{ this }})`. Mart incrementals use `where load_date >= dateadd('day', -1, max(load_date))` to allow late-arriving data to merge.
- **NULL-safe aggregation**: `stddev()` returns NULL for single-row groups. Use `coalesce(stddev_col, 0)` before feeding into `div0()` — `div0` handles zero divisors but not NULL divisors.
- **`dbt test -s marts`**: The transform DAG scopes tests to marts only. This avoids re-scanning the full staging tables (which have their own unique-key tests that are expensive at scale).

## Adding a new endpoint

1. `src/extractors/<name>.py` — `fetch_*` using `TflClient.get()`
2. `src/transformers/<name>.py` — `transform_*` returning flat row dicts with the four metadata columns
3. `sql/ddl_raw_tables.sql` — new `CREATE TABLE IF NOT EXISTS` with `VARIANT` column, `CLUSTER BY (ingestion_timestamp)`
4. `src/main.py` — new sub-command wired to extractor + transformer + `loader.insert_rows("<table>", rows)`
5. `tfl_staging/models/staging/<name>.sql` + `models/marts/<name>.sql` — dbt models
6. `dags/tfl_dag.py` — add a new `BashOperator` to `tfl_ingest` upstream of `dbt_refresh_staging`
