# TfL Data Ingestion Service

A portfolio-quality Python service that fetches live data from the [TfL Unified API](https://api.tfl.gov.uk) and loads it into Snowflake for downstream transformation with dbt and orchestration with Airflow.

---

## Project structure

```
tfl/
├── .env.example              # template — copy to .env and fill in values
├── .gitignore
├── requirements.txt
├── README.md
├── sql/
│   └── ddl_raw_tables.sql    # run once to create Snowflake RAW tables
└── src/
    ├── config.py             # env-var loading + validation
    ├── tfl_client.py         # authenticated httpx client
    ├── snowflake_loader.py   # generic bulk-insert loader
    ├── extractors/
    │   ├── line_status.py    # fetches /Line/Mode/*/Status
    │   └── arrivals.py       # fetches /StopPoint/{id}/Arrivals
    ├── transformers/
    │   ├── line_status.py    # normalises line status JSON → row dicts
    │   └── arrivals.py       # normalises arrivals JSON → row dicts
    └── main.py               # CLI entrypoint
```

---

## Quick start

### 1. Clone and create a virtual environment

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
# Open .env and fill in TFL_APP_KEY + all SNOWFLAKE_* values
```

Get a free TfL API key at <https://api-portal.tfl.gov.uk/>.

### 3. Create Snowflake tables (one-time)

Run `sql/ddl_raw_tables.sql` in a Snowflake worksheet or via SnowSQL:

```bash
snowsql -a <account> -u <user> -f sql/ddl_raw_tables.sql
```

### 4. Run the ingestion

**Line status** (all default modes — tube, Elizabeth line, Overground, DLR):

```bash
python src/main.py line-status
```

**Line status for specific modes:**

```bash
python src/main.py line-status --modes "tube,elizabeth-line"
```

**Arrivals for a single stop:**

```bash
python src/main.py arrivals --stop 940GZZLUOXC
```

`940GZZLUOXC` is the NaPTAN ID for Oxford Circus (London Underground). Look up other stop IDs at:

```
https://api.tfl.gov.uk/StopPoint/Search/{your_station_name}?app_key=YOUR_KEY
```

**Arrivals for multiple stops in one run:**

```bash
python src/main.py arrivals --stop 940GZZLUOXC --stop 490000173RA
```

---

## Environment variables

| Variable | Description |
|---|---|
| `TFL_APP_KEY` | TfL API application key |
| `SNOWFLAKE_ACCOUNT` | Snowflake account identifier (e.g. `abc12345.eu-west-1`) |
| `SNOWFLAKE_USER` | Snowflake username |
| `SNOWFLAKE_PASSWORD` | Snowflake password |
| `SNOWFLAKE_WAREHOUSE` | Virtual warehouse to use |
| `SNOWFLAKE_DATABASE` | Target database |
| `SNOWFLAKE_SCHEMA` | Target schema (use `RAW`) |
| `SNOWFLAKE_ROLE` | Role with INSERT privileges on the target schema |
| `LOG_LEVEL` | Optional — `DEBUG`, `INFO` (default), `WARNING`, `ERROR` |

---

## How this extends to Airflow + dbt

### Airflow

Each `main.py` sub-command maps cleanly to an Airflow task.  The simplest path is a `BashOperator` or `PythonOperator` wrapper:

```python
# Example Airflow DAG sketch (not production code)
from airflow.operators.bash import BashOperator

line_status_task = BashOperator(
    task_id="ingest_line_status",
    bash_command="python /opt/tfl/src/main.py line-status",
)

arrivals_task = BashOperator(
    task_id="ingest_arrivals",
    bash_command="python /opt/tfl/src/main.py arrivals --stop 940GZZLUOXC",
)

line_status_task >> arrivals_task
```

Credentials are passed as Airflow Variables or a `dotenv` file mounted at runtime — no code changes needed.

### dbt

The RAW tables are the source layer for dbt.  A typical layering looks like:

```
RAW schema          ← this service writes here
  raw_tfl_line_status
  raw_tfl_arrivals

STAGING schema      ← dbt `stg_` models: de-duplicate, cast types
  stg_tfl_line_status
  stg_tfl_arrivals

MART schema         ← dbt fact/dim models for BI / analytics
  fct_service_disruptions
  dim_lines
```

Add a `sources.yml` in your dbt project pointing at the RAW schema:

```yaml
# models/staging/sources.yml
sources:
  - name: raw
    schema: RAW
    tables:
      - name: raw_tfl_line_status
      - name: raw_tfl_arrivals
```

---

## Adding a new endpoint

1. Add `src/extractors/my_endpoint.py` with a `fetch_*` function.
2. Add `src/transformers/my_endpoint.py` with a `transform_*` function.
3. Add a Snowflake DDL block to `sql/ddl_raw_tables.sql`.
4. Add a sub-command to `src/main.py`.

No other files need to change.

---

## Architecture notes

- **httpx** — uses `HTTPTransport(retries=3)` for automatic connection-level retries plus a fine-grained `Timeout` object. HTTP-level errors (4xx/5xx) are raised immediately via `raise_for_status()` rather than retried silently.
- **tenacity** is included in `requirements.txt` for step-level retry logic if you need it for custom backoff strategies (e.g. 429 rate-limit handling).
- **Raw payloads** are stored as a JSON string in the `raw_payload` column (`VARIANT` type in Snowflake) so you can always replay transformation logic without hitting the API again.
- **Ingestion metadata** (`ingestion_timestamp`, `load_date`, `source_endpoint`) on every row makes it straightforward to write dbt incremental models filtered by `load_date`.
