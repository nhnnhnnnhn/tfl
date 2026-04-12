# TfL Data Pipeline

A portfolio-quality end-to-end data pipeline that fetches live data from the [TfL Unified API](https://api.tfl.gov.uk), loads it into PostgreSQL, transforms it with dbt, orchestrates everything with Airflow, and visualises it in Power BI.

**This is the PostgreSQL branch.** The `main` branch uses Snowflake.

## Pipeline overview

```mermaid
flowchart LR

%% ---------- STYLES ----------
classDef source fill:#dbeafe,stroke:#2563eb,stroke-width:2px,color:#1e3a8a
classDef ingest fill:#fef3c7,stroke:#d97706,stroke-width:2px,color:#92400e
classDef storage fill:#e0f2fe,stroke:#0891b2,stroke-width:2px,color:#0c4a6e
classDef transform fill:#dcfce7,stroke:#16a34a,stroke-width:2px,color:#14532d
classDef serve fill:#f3e8ff,stroke:#9333ea,stroke-width:2px,color:#581c87
classDef orchestration fill:#fff7ed,stroke:#f97316,stroke-width:2px,color:#7c2d12

%% ---------- PIPELINE ----------
subgraph S["SOURCE"]
    A["🌐 TfL API"]
end

subgraph I["INGESTION"]
    B["🐍 Python Extract"]
end

subgraph W["DATA WAREHOUSE"]
    C["🐘 PostgreSQL"]
end

subgraph T["TRANSFORM"]
    D["🔧 dbt Models"]
end

subgraph V["VISUALIZE"]
    E["📊 Power BI"]
end

subgraph O["ORCHESTRATION"]
    F["⏱ Airflow"]
end

A -->|"Fetch"| B
B -->|"Load"| C
C -->|"Transform"| D
D -->|"Visualize"| E

F -.-> B
F -.-> D

%% ---------- CLASSES ----------
class A source
class B ingest
class C storage
class D transform
class E serve
class F orchestration
```

---

## Stack

| Layer | Technology |
|---|---|
| Ingestion | Python 3.11 · httpx · psycopg2 |
| Warehouse | PostgreSQL 16 (raw + staging schemas) |
| Transform | dbt 1.11 (dbt-postgres) |
| Orchestration | Apache Airflow 2.10 (Docker · LocalExecutor) |
| Visualisation | Power BI |
| CI / CD | GitHub Actions → SSH deploy via Tailscale |

---

## Quick start

### 1. Clone and install

```bash
git clone https://github.com/nhnnhnnnhn/tfl/
cd tfl
git checkout postgresql-migration
python -m venv .venv
source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### 2. Set up credentials

```bash
cp .env.example .env
# Fill in TFL_APP_KEY + all POSTGRES_* values
```

Get a free TfL API key at <https://api-portal.tfl.gov.uk/>.

### 3. Create raw tables (one-time)

```bash
psql -h <host> -U <user> -d <dbname> -f sql/ddl_raw_tables.sql
```

Then create the dbt output schema:

```sql
\c tfl_db
CREATE SCHEMA IF NOT EXISTS staging;
GRANT ALL ON SCHEMA staging TO <your_user>;
```

### 4. Run ingestion manually

```bash
python src/main.py line-status
python src/main.py arrivals --stop 940GZZLUOXC --stop 940GZZLUKSX
```

---

## Running with Docker (full stack)

```bash
# First-time setup
docker compose build
docker compose up -d postgres
docker compose up airflow-init

# Start Airflow
docker compose up -d airflow-webserver airflow-scheduler
```

Airflow UI: <http://localhost:8080> — credentials: `admin` / value of `AIRFLOW_ADMIN_PASSWORD` in `.env`.

---

## Orchestration

Two Airflow DAGs run on different schedules:

**`tfl_ingest` — every 15 minutes**
```
ingest_line_status ──┐
                     ├──► dbt_refresh_staging ──► dbt_snapshot
ingest_arrivals    ──┘
```

**`tfl_transform` — every hour**
```
dbt_run (-s marts) ──► dbt_test (-s marts)
```

---

## dbt layer

**Staging** (incremental tables in `staging` schema):

| Model | Unique key | Notes |
|---|---|---|
| `stg_tfl_line_status` | `(line_id, ingestion_timestamp, status_severity)` | Pass-through merge |
| `stg_tfl_arrivals` | `prediction_id` | De-duplicates via `ROW_NUMBER()` |

**Snapshot** (SCD Type 2):

| Snapshot | Strategy | Tracks |
|---|---|---|
| `snap_tfl_line_status` | `check` on severity + description + reason | When each line's status changes |

**Marts**:

| Model | Grain | Type |
|---|---|---|
| `mart_current_line_status` | line | view |
| `mart_incoming_trains` | stop × prediction | view |
| `mart_station_disruption` | station | view |
| `mart_line_disruptions` | line × ingestion run | incremental |
| `mart_line_reliability` | line × day | incremental |
| `mart_line_consistency` | line × day | incremental |
| `mart_arrivals_by_station` | station × day × hour | incremental |
| `mart_arrivals_by_line` | line × day × hour | incremental |

---

## Environment variables

| Variable | Required | Description |
|---|---|---|
| `TFL_APP_KEY` | ✅ | TfL API application key |
| `POSTGRES_HOST` | ✅ | PostgreSQL host (e.g. `localhost` or `postgres` in Docker) |
| `POSTGRES_PORT` | ✅ | PostgreSQL port (default `5432`) |
| `POSTGRES_DB` | ✅ | Target database (e.g. `tfl_db`) |
| `POSTGRES_USER` | ✅ | PostgreSQL username |
| `POSTGRES_PASSWORD` | ✅ | PostgreSQL password |
| `AIRFLOW_SECRET_KEY` | Docker only | Airflow webserver secret key |
| `AIRFLOW_ADMIN_PASSWORD` | Docker only | Admin UI password |
| `TELEGRAM_BOT_TOKEN` | Optional | DAG success/failure notifications |
| `TELEGRAM_CHAT_ID` | Optional | Telegram chat to notify |
| `LOG_LEVEL` | Optional | `DEBUG` / `INFO` (default) / `WARNING` / `ERROR` |

---

## CI / CD

Every push and PR to `main` runs:
1. **lint** — `ruff check src/ dags/`
2. **docker-build** — builds the image (no push)

On merge to `main`, a **deploy** job SSHs into the server via Tailscale and runs `git pull && docker compose up --build -d`.
