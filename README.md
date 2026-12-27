# TfL Data Pipeline

A portfolio-quality end-to-end data pipeline that fetches live data from the [TfL Unified API](https://api.tfl.gov.uk), streams it through Kafka into ClickHouse, builds the history with dbt and Airflow, and visualises it in Power BI.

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

subgraph I["EXTRACT & LOAD"]
    B["🐍 Python\n(Extract + Load)"]
end

subgraph W["DATA WAREHOUSE · ClickHouse"]
    K["📨 Kafka topics"]
    C["📥 raw database"]
    D["🔧 dbt Models\n(STAGING → MARTS)"]
end

subgraph V["VISUALIZE"]
    E["📊 Power BI"]
end

subgraph O["ORCHESTRATION"]
    F["⏱ Airflow"]
end

A -->|"Extract"| B
B -->|"Live feed, all the time"| K
K -->|"Kafka engine + views"| C
B -->|"Snapshot, every 15 min"| C
C -->|"Transform\n(in-warehouse)"| D
D -->|"Serve"| E

F -.-> B
F -.-> D

%% ---------- CLASSES ----------
class A source
class B ingest
class C storage
class K storage
class D transform
class E serve
class F orchestration
```

---

## Stack

| Layer | Technology |
|---|---|
| Ingestion | Python 3.12 · httpx · clickhouse-connect |
| Live feed | Kafka 4.3 (Strimzi), read by ClickHouse itself |
| Warehouse | ClickHouse 26.12 (databases `raw`, `staging`, `marts`), self-hosted on OpenShift |
| Transform | dbt 1.12 (dbt-clickhouse) |
| Orchestration | Apache Airflow 3.2 (KubernetesExecutor); every task is a pod of the `tfl` image |
| Visualisation | Power BI |
| CI / CD | GitHub Actions; the image is built on the cluster |

---

## Power BI demos

> These screenshots predate the ClickHouse migration: their wait times, consistency scores and
> disruption levels use the old definitions, and three stations were mislabelled.

### Operational dashboard

![Operational dashboard demo](asset/operational%20dashboard.png)

### Performance dashboard

![Performance dashboard demo](asset/performance%20dashboard.png)

---

## Quick start

### 1. Clone and install

```bash
git clone https://github.com/nhnnhnnnhn/tfl/
cd tfl
python -m venv .venv
source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### 2. Set up credentials

```bash
cp .env.example .env
# Fill in TFL_APP_KEY + the CLICKHOUSE_* values
```

Get a free TfL API key at <https://api-portal.tfl.gov.uk/>.

### 3. Start ClickHouse and create the tables

Local container (creates the databases and tables on first start):

```bash
docker compose up -d clickhouse
```

On an existing server, run [`sql/clickhouse_raw.sql`](sql/clickhouse_raw.sql) once; it is safe to run again.
Behind an OpenShift Route, set `CLICKHOUSE_PORT=443` and `CLICKHOUSE_SECURE=true`.
If the Route uses the cluster's own ingress CA, Python does not trust it, even when the operating system does.
Point `SSL_CERT_FILE` at a PEM file with the public roots (`python -m certifi`) plus that CA.
Inside the cluster, use the Service on port 8123 instead.

### 4. Run ingestion manually

```bash
python src/main.py line-status
python src/main.py arrivals --stop 940GZZLUOXC --stop 940GZZLUKSX
```

### 5. Build the dbt models once

```bash
pip install -r requirements-dbt.txt      # use a separate virtualenv
cd tfl_staging && dbt build --profiles-dir .
```

This loads the seeds and creates the views that the 15-minute snapshot needs.

### 6. Run the tests

```bash
pip install pytest
CLICKHOUSE_HOST=localhost pytest          # without CLICKHOUSE_HOST only the unit tests run
```

---

## Running on OpenShift

See [`deploy/openshift/README.md`](deploy/openshift/README.md).

---

## Live feed

```
TfL API ──► tfl-stream ──► Kafka ──► ClickHouse raw.*_stream ──► marts.mart_live_*
```

`python src/main.py stream` asks TfL for every prediction of the network every 15 seconds
(`STREAM_INTERVAL_SECS`) and publishes the boards that TfL has recalculated. A board is all
predictions of one line at one station. ClickHouse reads the topics itself, and the `mart_live_*`
views read the newest board, so nothing has to be scheduled.

TfL is the limit: its caches hold a response for up to a minute, so predictions are typically 30 to
90 seconds old when they arrive (measured on 27 December 2026). Its SignalR push feed accepted a
subscription that day but sent nothing. `age_secs` in `mart_live_arrivals` shows the real age.

---

## Orchestration

Two Airflow DAGs run on different schedules:

**`tfl_ingest` — every 15 minutes**
```
ingest_line_status ──┐
                     ├──► dbt_staging_snapshot
ingest_arrivals    ──┘
```

**`tfl_transform` — every hour, at :10**
```
dbt_source_freshness ──► dbt_build (-s intermediate marts)
```

---

## dbt layer

**Staging** (incremental, database `staging`):

| Model | Unique key | Notes |
|---|---|---|
| `stg_tfl_line_status` | `status_key` | Every concurrent status of every run |
| `stg_tfl_arrivals` | `arrival_key` | Every snapshot is kept; adds London date and hour |

**Intermediate** (database `staging`):

| Model | Grain | Notes |
|---|---|---|
| `int_line_statuses` | status row | Adds the disruption level from the `line_status_severity` seed |
| `int_line_status_worst` | line × run | Worst concurrent status |
| `int_headways` | train with a train ahead | Predicted gap to the previous train at the platform |

**Snapshot**: `snap_tfl_line_status` (SCD Type 2) records when a line's worst status changes.

**Marts** (database `marts`):

| Model | Grain | Type |
|---|---|---|
| `mart_current_line_status` | line | view |
| `mart_incoming_trains` | prediction | view |
| `mart_station_disruption` | station | view |
| `mart_live_arrivals` | train due at a platform | view on the live feed |
| `mart_live_line_status` | line | view on the live feed |
| `mart_line_disruptions` | line × run × status | incremental |
| `mart_line_reliability` | line × day | incremental |
| `mart_line_consistency` | line × day | incremental |
| `mart_arrivals_by_station` | station × day × hour | incremental |
| `mart_arrivals_by_line` | line × day × hour | incremental |

### Metric definitions

- **Headway** is the gap between consecutive trains due at one platform in one snapshot. It is a *predicted* headway: TfL's feed has no actual arrival times.
- **Expected wait** is `sum(h²) / (2·sum(h))`, the mean wait of a passenger who turns up at random.
- **Consistency score** is `100 × (1 − stddev / mean)` of gaps at the same platform and hour.
- **Reliability score** is the share of runs with Good Service, counting only runs in which the line was meant to operate.
- Days, hours and peaks are London time (`service_date`, `hour_of_day`).

---

## Environment variables

| Variable | Required | Description |
|---|---|---|
| `TFL_APP_KEY` | ✅ | TfL API application key |
| `CLICKHOUSE_HOST` | ✅ | ClickHouse host (HTTP interface) |
| `CLICKHOUSE_PORT` | Optional | Default `8123`; `443` through the OpenShift Route |
| `CLICKHOUSE_SECURE` | Optional | `true` for HTTPS |
| `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD` | ✅ | Ingestion user |
| `CLICKHOUSE_DBT_USER` / `CLICKHOUSE_DBT_PASSWORD` | — | Separate dbt user; empty means the user above |
| `DBT_TARGET` | Optional | `prod` writes to `staging` and `marts`; `dev` adds the `DBT_DEV_SCHEMA` prefix |
| `KAFKA_BOOTSTRAP_SERVERS` | for the live feed | Kafka brokers |
| `KAFKA_USERNAME` / `KAFKA_PASSWORD` | for the live feed | SCRAM-SHA-512 login |
| `STREAM_INTERVAL_SECS` | Optional | Seconds between polls, default `15` |
| `TELEGRAM_BOT_TOKEN` | Optional | Message when a DAG run fails |
| `TELEGRAM_CHAT_ID` | Optional | Telegram chat to notify |
| `LOG_LEVEL` | Optional | `DEBUG` / `INFO` (default) / `WARNING` / `ERROR` |

---

## CI

Every push and PR to `main` runs:
1. **lint** — `ruff check src/ dags/ tests/`
2. **test** — unit tests, then loader and dbt end to end on a ClickHouse container
3. **dag** — loads the DAG file with Airflow 3.2.2
4. **docker-build** — builds the image and runs it with a random UID, as OpenShift does

Nothing is deployed from CI: see [`deploy/openshift/README.md`](deploy/openshift/README.md).
