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
dbt run            # build staging views + mart tables
dbt test           # run schema tests (not_null, unique)
dbt run -s staging # run only staging layer
dbt run -s marts   # run only marts layer
dbt run -s mart_line_reliability   # run a single model
```

## Docker (full stack)

The Docker setup bundles the ingestion service, dbt, and Airflow into a single custom image (`tfl-airflow:latest`).

```bash
# First-time setup
docker compose build
docker compose up -d postgres
docker compose up airflow-init      # runs db upgrade + creates admin user, then exits

# Start the stack
docker compose up -d airflow-webserver airflow-scheduler

# Airflow UI: http://localhost:8080
# Credentials: admin / value of AIRFLOW_ADMIN_PASSWORD in .env

# Restart scheduler only (picks up DAG/code changes without full rebuild)
docker compose restart airflow-scheduler
```

`src/`, `tfl_staging/`, and `dags/` are bind-mounted read-only — code changes there do **not** require `docker compose build`. A rebuild is only needed when `Dockerfile`, `requirements.txt`, or `scripts/entrypoint.sh` changes.

## Environment

Copy `.env.example` → `.env` and fill in values. `config.py` calls `load_dotenv()` at import time and raises `EnvironmentError` with a clear message if any required variable is missing.

Required variables: `TFL_APP_KEY`, `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA`, `SNOWFLAKE_ROLE`.

Docker-only variables: `AIRFLOW_SECRET_KEY` (generate with `python -c "import secrets; print(secrets.token_hex(32))"`), `AIRFLOW_ADMIN_PASSWORD`.

Optional Telegram notifications: `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`. If unset, notifications are silently skipped — the pipeline still runs.

## Snowflake setup (one-time)

```bash
snowsql -a <account> -u <user> -f sql/ddl_raw_tables.sql
```

Update the `USE DATABASE TFL_DB;` line in the DDL file to match `SNOWFLAKE_DATABASE` before running. Also create the dbt output schema if it doesn't exist:

```sql
USE DATABASE TFL_DB;
CREATE SCHEMA IF NOT EXISTS STAGING;
GRANT ALL ON SCHEMA STAGING TO ROLE SYSADMIN;
```

## Architecture

The full pipeline is: **TfL API → RAW → STAGING → MARTS → Power BI**

```
extractor → transformer → loader     (Python, writes to RAW schema)
                    ↓
              dbt staging             (views in STAGING schema, de-duplication)
                    ↓
              dbt marts               (tables in STAGING schema, aggregated for BI)
```

### Ingestion layer (`src/`)

- **`tfl_client.py` — `TflClient`**: httpx client. Injects `app_key` into every request. `HTTPTransport(retries=3)` for connection retries; `raise_for_status()` for HTTP errors. Context manager.
- **`extractors/`**: One file per TfL endpoint. Each `fetch_*` returns the raw `list[dict]` unchanged.
- **`transformers/`**: One file per dataset. Each `transform_*` returns flat row dicts with four mandatory metadata columns: `ingestion_timestamp`, `load_date`, `source_endpoint`, `raw_payload`. The `raw_payload` value is passed as a raw `dict` — the loader handles VARIANT serialisation.
- **`snowflake_loader.py` — `SnowflakeLoader`**: Generic. Detects `dict`/`list` column values and uses `PARSE_JSON(%s)` in `INSERT INTO … SELECT` form (not `VALUES`) to load them into Snowflake VARIANT columns. Runs individual `cursor.execute()` per row (not `executemany`) because Snowflake's multi-row rewrite optimisation is incompatible with `INSERT…SELECT`.
- **`config.py`**: Frozen dataclasses loaded from env vars. Import-time `load_dotenv()`.
- **`main.py`**: Wires the three stages. `run_line_status` exits on error; `run_arrivals` continues per-stop so one bad stop doesn't abort the rest.
- **`notifications.py`**: Telegram callbacks for Airflow (`on_success`, `on_failure`). Both are DAG-level callbacks — `on_failure` fires on any task failure, `on_success` fires when the full DAG run completes. Notification errors are swallowed so they never fail the pipeline.

### dbt layer (`tfl_staging/`)

- **Sources**: `TFL_DB.RAW` — the two tables written by the ingestion service.
- **Staging** (`models/staging/`, materialized as views): Light pass-through cleaning. `stg_tfl_arrivals` de-duplicates by `prediction_id` keeping the latest `ingestion_timestamp` via `ROW_NUMBER()`.
- **Marts** (`models/marts/`, materialized as tables):

| Model | Grain | Powers |
|---|---|---|
| `mart_current_line_status` | line_id (unique) | Current status snapshot per line |
| `mart_line_disruptions` | line × ingestion run | Historical disruption log |
| `mart_line_reliability` | line × date | Reliability score, disruption count |
| `mart_arrivals_by_station` | station × date × hour | Wait times, peak/off-peak by station |
| `mart_arrivals_by_line` | line × date × hour | Wait times, stddev, peak/off-peak by line |
| `mart_incoming_trains` | prediction (last 30 min) | Real-time next trains board |
| `mart_station_disruption` | naptan_id (unique) | Station map: worst disruption per station aggregated from all lines serving it via `SPLIT_TO_TABLE` |
| `mart_line_consistency` | line × date | Consistency score (0–100), bunching ratio, peak vs off-peak stddev |

- **Seeds** (`seeds/`): `stations.csv` — TfL station reference data (naptan_id, name, lat/lon, zone, borough, modes, lines). Generated by `scripts/fetch_stations.py`; commit the CSV and run `dbt seed` to reload. Required by `mart_station_disruption`.

### Orchestration (`dags/`)

Single DAG `tfl_pipeline` runs every 15 minutes via Airflow `LocalExecutor`. Task graph:

```
ingest_line_status ──┐
                     ├──► dbt_run ──► dbt_test
ingest_arrivals    ──┘
```

`catchup=False`, `max_active_runs=1`, `retries=2`. DAG-level `on_success_callback` and `on_failure_callback` send Telegram messages. The callbacks are imported from `src/notifications.py` via `sys.path.insert(0, "/opt/airflow/src")`.

### Docker (`Dockerfile`, `docker-compose.yml`, `scripts/`)

- Single image based on `apache/airflow:2.10.5` with `dbt-snowflake==1.11.8` + `requirements.txt`.
- `scripts/entrypoint.sh` generates `~/.dbt/profiles.yml` from env vars at container startup (so it never needs to be committed to git) then `exec`s the Airflow process.
- `DBT_PROFILES_DIR=/opt/airflow/.dbt` is set in the compose environment.
- `src/` and `tfl_staging/` are bind-mounted read-only — code changes don't require an image rebuild.

## Generating station seed data

Run once (or when TfL opens new stations):

```bash
python scripts/fetch_stations.py   # writes tfl_staging/seeds/stations.csv
cd tfl_staging && dbt seed         # loads CSV → STAGING.stations
```

`scripts/fetch_stations.py` pages through `/StopPoint/Mode/{modes}`, filters to `NaptanMetroStation` and `NaptanRailStation` stop types, de-duplicates by `naptanId`, and strips verbose TfL name suffixes. Uses `load_tfl_config()` from `src/config.py` — requires `TFL_APP_KEY` in `.env`.

## Adding a new endpoint

1. `src/extractors/<name>.py` — `fetch_*` function using `TflClient.get()`
2. `src/transformers/<name>.py` — `transform_*` returning flat row dicts with the four metadata columns; pass `dict`/`list` values as-is (don't call `json.dumps`)
3. `sql/ddl_raw_tables.sql` — new `CREATE TABLE IF NOT EXISTS` block with a `VARIANT` column for `raw_payload`
4. `src/main.py` — new sub-command wired to extractor + transformer + `loader.insert_rows("<table>", rows)`
5. `tfl_staging/models/staging/<name>.sql` + `tfl_staging/models/marts/<name>.sql` — dbt models
6. `dags/tfl_dag.py` — add a new `BashOperator` task upstream of `dbt_run`

## Key conventions

- **`raw_payload` column**: Every RAW table stores the full source JSON as VARIANT. Transformers pass the raw `dict` — never call `json.dumps` in transformers. The loader wraps it with `PARSE_JSON()` automatically.
- **Metadata columns**: `ingestion_timestamp` (UTC `datetime`), `load_date` (`.date()`), `source_endpoint` (API path string), `raw_payload` must be on every row dict. Transformers own this, not the loader.
- **TfL auth**: `app_key` query parameter only. `app_id` is no longer used and must not be added.
- **Table name in `insert_rows`**: Pass unqualified name (e.g. `"raw_tfl_line_status"`); the loader uses the schema from `SnowflakeConfig`. Pass fully-qualified only to target a different schema.
- **dbt schema split**: Ingestion writes to `RAW` (set by `SNOWFLAKE_SCHEMA` env var). dbt reads from `RAW` and writes to `STAGING` (hardcoded in `scripts/entrypoint.sh` and `~/.dbt/profiles.yml`).
- **Snowflake SQL constraints in dbt**: Do not use `MIN_BY()` — it fails when the sort column comes from a CTE. Use `QUALIFY ROW_NUMBER() OVER (PARTITION BY … ORDER BY …) = 1` instead. Do not combine `LISTAGG(DISTINCT …)` with `WITHIN GROUP (ORDER BY …)` — Snowflake rejects this combination.
- **`mart_station_disruption` depends on `stations` seed**: always run `dbt seed` before `dbt run` in a fresh environment, or the seed table will be missing and the mart will fail.
- **Power BI data model**: `mart_current_line_status`, `mart_incoming_trains`, and `mart_station_disruption` use DirectQuery (real-time); all other marts and the `stations` seed use Import. Enable Composite Model in Power BI options to mix both modes. Never pull `line_name` for an axis from a different table than the one the measures query — filter context will not propagate across marts that have no defined relationship.
