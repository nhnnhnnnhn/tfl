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

dbt commands run from inside `tfl_staging/`. `profiles.yml` is committed there and reads the `CLICKHOUSE_*` variables and `DBT_TARGET` from the environment. Install dbt from `requirements-dbt.txt` in its own virtualenv.

```bash
cd tfl_staging
export DBT_PROFILES_DIR=.
dbt build                       # seeds, models, snapshot and tests; run once in a new environment
dbt run -s staging              # staging only (tfl_ingest DAG)
dbt snapshot                    # snap_tfl_line_status (tfl_ingest DAG)
dbt build -s intermediate marts # hourly DAG
dbt run --full-refresh -s mart_line_consistency   # recovery for one model
```

Target `prod` writes to the databases `staging` and `marts`. Any other target writes to `<DBT_DEV_SCHEMA>_staging` and `<DBT_DEV_SCHEMA>_marts`.

Snapshots do not support `--full-refresh`; to rebuild: `DROP TABLE staging.snap_tfl_line_status`, then `dbt snapshot`.

## Tests

```bash
pytest tests/test_ingestion.py                  # no network, no database
CLICKHOUSE_HOST=localhost CLICKHOUSE_USER=... CLICKHOUSE_PASSWORD=... pytest
```

`tests/integration` runs the DDL, the real loader and `dbt build` on a real ClickHouse. It creates and drops the databases `it_raw`, `it_staging`, `it_marts`.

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
ruff check src/ dags/ tests/
```

CI runs this automatically on every push and PR.

## CI / CD

`.github/workflows/ci-cd.yml` runs on every push/PR to `main`:
1. **lint** — ruff
2. **test** — pytest with a ClickHouse service container
3. **docker-build** — builds the image without pushing

**deploy** runs only when the workflow is started by hand on `main` (`workflow_dispatch`): SSH over Tailscale, `git pull`, `docker compose up --build -d`.

Required GitHub Secrets: `TS_OAUTH_CLIENT_ID`, `TS_OAUTH_SECRET`, `DEPLOY_HOST`, `DEPLOY_USER`, `DEPLOY_SSH_KEY`, `DEPLOY_PATH`.

## Environment

Copy `.env.example` → `.env` and fill in values. `config.py` calls `load_dotenv()` at import time and raises `EnvironmentError` with a clear message if any required variable is missing.

Required variables: `TFL_APP_KEY`, `CLICKHOUSE_HOST`, `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`. Optional: `CLICKHOUSE_DBT_USER` and `CLICKHOUSE_DBT_PASSWORD` (a separate dbt user; empty means the same user), `CLICKHOUSE_PORT` (8123), `CLICKHOUSE_SECURE` (false), `CLICKHOUSE_RAW_DATABASE` (raw), `DBT_TARGET`.

Docker-only: `AIRFLOW_SECRET_KEY`, `AIRFLOW_ADMIN_PASSWORD`.

Optional: `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` — if set, Airflow DAG success/failure callbacks send a Telegram message.

## ClickHouse setup (one-time)

`sql/clickhouse_raw.sql` creates the three databases and the raw tables; it is safe to run again. The local container (`docker compose --profile local up -d clickhouse`) runs it on first start. Production is an existing ClickHouse on OpenShift, reached over its HTTPS Route (`CLICKHOUSE_PORT=443`, `CLICKHOUSE_SECURE=true`).

## Architecture

**Full pipeline:** TfL API → raw → staging → marts → Power BI

### Orchestration — two DAGs

`dags/tfl_dag.py` defines **two DAGs** with different schedules:

**`tfl_ingest` (every 15 minutes)**
```
ingest_line_status ──┐
                     ├──► dbt_refresh_staging ──► dbt_snapshot
ingest_arrivals    ──┘
```
The view-based marts (`mart_current_line_status`, `mart_station_disruption`, `mart_incoming_trains`) read staging, so they are fresh after each run. `dbt_snapshot` reads views created by `dbt build`, hence the one-time build in a new environment.

**`tfl_transform` (hourly at :10)**
```
dbt_source_freshness ──► dbt_build (-s intermediate marts)
```

### Ingestion layer (`src/`)

- **`tfl_client.py` — `TflClient`**: httpx client. Injects `app_key`, retries network errors, 429 and 5xx. Raises `TflApiError`, never httpx's error, because httpx puts the URL (and so the key) in the message.
- **`extractors/`**: One file per TfL endpoint. Each `fetch_*` returns the raw `list[dict]` unchanged.
- **`transformers/`**: One file per dataset. Each `transform_*` returns flat row dicts with four mandatory metadata columns: `ingestion_timestamp`, `load_date`, `source_endpoint`, `raw_payload`. Pass `dict`/`list` values as-is — never call `json.dumps` in transformers.
- **`clickhouse_loader.py` — `ClickHouseLoader`**: one INSERT per `insert_rows` call, over HTTP. Pass a whole run's rows at once; many small inserts create many small parts.
- **`stops.py`**: stops polled for arrivals. A test checks the names against `stations.csv`.
- **`notifications.py`**: Telegram `on_success` / `on_failure` callbacks for Airflow DAGs. Silently no-ops if credentials are missing.
- **`config.py`**: Frozen dataclasses loaded from env vars. Import-time `load_dotenv()`.

### dbt layer (`tfl_staging/`)

**Staging** (incremental): `stg_tfl_arrivals` keeps every snapshot, key `arrival_key`; `stg_tfl_line_status` keeps every concurrent status, key `status_key`. Both add `service_date` (London).

**Intermediate**: `int_line_statuses` (disruption level from the `line_status_severity` seed), `int_line_status_worst` (one row per line per run), `int_headways` (predicted gap to the previous train at a platform).

**Marts**:

| Model | Grain | Materialization |
|-------|-------|-----------------|
| `mart_line_disruptions` | line × run × status | incremental |
| `mart_line_reliability` | (line_id, service_date) | incremental |
| `mart_line_consistency` | (line_id, service_date) | incremental |
| `mart_arrivals_by_station` | (naptan_id, service_date, hour_of_day) | incremental |
| `mart_arrivals_by_line` | (line_id, service_date, hour_of_day) | incremental |
| `mart_current_line_status` | line_id | view |
| `mart_incoming_trains` | arrival_key | view |
| `mart_station_disruption` | naptan_id | view |

**Seeds**: `stations.csv` (from `scripts/fetch_stations.py`) and `line_status_severity.csv`.

**Snapshot**: `snap_tfl_line_status`, SCD Type 2 of each line's worst status (`check` strategy).

### Docker (`Dockerfile`, `docker-compose.yml`)

- Single image based on `apache/airflow:2.10.5`; dbt is in its own virtualenv (`requirements-dbt.txt`).
- `DBT_PROFILES_DIR` points at `tfl_staging/`, whose `profiles.yml` reads credentials from the environment.
- `src/`, `tfl_staging/`, and `dags/` are bind-mounted read-only — code changes don't require a rebuild (only dependency changes do).

## Key conventions

- **`raw_payload` column**: Every raw table stores the full source JSON as text. Transformers pass the raw `dict`; the loader serialises it.
- **Metadata columns**: `ingestion_timestamp` (UTC `datetime`), `load_date` (`.date()`), `source_endpoint` (API path string), `raw_payload` must be on every row dict. Transformers own this, not the loader.
- **TfL auth**: `app_key` query parameter only. `app_id` is no longer used.
- **Failures must be loud**: a run that loses any part of its data exits with code 1, after loading what it did get.
- **Never log a URL**: `app_key` and the Telegram token are part of theirs.
- **`time_to_station` is not a waiting time**: it is how far away a predicted train is. Use `int_headways`.
- **Severity codes are labels, not a scale**: join `line_status_severity`, never compare `status_severity < 10`.
- **London time**: use the `london_time`, `day_of_week` and `period_type` macros. ClickHouse returns 7, not 0, for Sunday.
- **NULLs in joins**: ClickHouse fills unmatched LEFT JOIN rows with defaults unless `join_use_nulls = 1`. dbt sets it, but a view runs with its reader's settings, so views must give the same result either way.
- **Incremental models**: `delete+insert` on a unique key plus the `incremental_since` macro, which reprocesses a short overlap. dbt-clickhouse has no `merge`.

## Adding a new endpoint

1. `src/extractors/<name>.py` — `fetch_*` using `TflClient.get()`
2. `src/transformers/<name>.py` — `transform_*` returning flat row dicts with the four metadata columns
3. `sql/clickhouse_raw.sql` — new `CREATE TABLE IF NOT EXISTS`, `ORDER BY` starting with `ingestion_timestamp`
4. `src/main.py` — new sub-command wired to extractor + transformer + `loader.insert_rows("<table>", rows)`
5. `tfl_staging/models/staging/<name>.sql` + `models/marts/<name>.sql` — dbt models with tests
6. `dags/tfl_dag.py` — add a new `BashOperator` to `tfl_ingest` upstream of `dbt_refresh_staging`
