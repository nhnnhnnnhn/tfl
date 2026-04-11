"""
dags/tfl_dag.py — TfL data pipeline, split into two DAGs:

  tfl_ingest   — runs every 15 minutes: fetch TfL API → INSERT into RAW tables
                 + update stg_tfl_arrivals incremental table (cheap merge).
                 mart_incoming_trains is a view on stg_tfl_arrivals so it stays
                 fresh automatically after each ingest.

  tfl_transform — runs hourly: rebuild the 5 historical mart tables incrementally.
                  dbt_test runs after so schema tests gate the mart refresh.

Cost rationale: Python INSERTs and the stg merge are near-zero Snowflake credit.
All expensive CREATE TABLE AS SELECT work happens once per hour, not 4× per hour.
"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta

from airflow.models.dag import DAG
from airflow.operators.bash import BashOperator

# src/ is bind-mounted at /opt/airflow/src inside the container.
sys.path.insert(0, "/opt/airflow/src")
from notifications import on_failure, on_success  # noqa: E402

ARRIVAL_STOP_IDS = [
    "940GZZLUOXC",  # Oxford Circus          (Central / Victoria / Bakerloo)
    "940GZZLUKSX",  # King's Cross            (Northern / Piccadilly / Victoria / Circle)
    "940GZZLUVIC",  # Victoria                (Victoria / District / Circle)
    "940GZZLUWSP",  # Waterloo                (Jubilee / Northern / Bakerloo)
    "940GZZLULGN",  # London Bridge           (Jubilee / Northern)
    "940GZZLUPAC",  # Paddington              (Bakerloo / District / Circle)
    "940GZZLULVT",  # Liverpool Street        (Central / Circle / H&C)
    "940GZZLUCGN",  # Canary Wharf            (Jubilee)
    "940GZZLUGPK",  # Green Park              (Jubilee / Victoria / Piccadilly)
    "490000173RA",  # Bus stop (multi-modal example)
]

_STOP_FLAGS = " ".join(f"--stop {sid}" for sid in ARRIVAL_STOP_IDS)

PROJECT_DIR = "/opt/airflow"
DBT_PROJECT_DIR = f"{PROJECT_DIR}/tfl_staging"
DBT_FLAGS = "--profiles-dir $DBT_PROFILES_DIR --log-path /tmp/dbt --target-path /tmp/dbt-target"

_default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}

# ---------------------------------------------------------------------------
# DAG 1: ingest — every 15 minutes
# Fetches TfL API and writes to RAW. Also updates stg_tfl_arrivals so that
# mart_incoming_trains (a view) always reflects the latest predictions.
# ---------------------------------------------------------------------------
with DAG(
    dag_id="tfl_ingest",
    description="Fetch TfL API → RAW tables + refresh stg_tfl_arrivals.",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=_default_args,
    tags=["tfl", "portfolio"],
    on_failure_callback=on_failure,
) as ingest_dag:

    ingest_line_status = BashOperator(
        task_id="ingest_line_status",
        bash_command=f"cd {PROJECT_DIR} && python src/main.py line-status",
    )

    ingest_arrivals = BashOperator(
        task_id="ingest_arrivals",
        bash_command=f"cd {PROJECT_DIR} && python src/main.py arrivals {_STOP_FLAGS}",
    )

    # Incremental merge: only processes rows newer than the current table max.
    # Near-zero cost compared to a full dbt run.
    dbt_refresh_staging = BashOperator(
        task_id="dbt_refresh_staging",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && dbt run -s stg_tfl_arrivals {DBT_FLAGS}"
        ),
    )

    [ingest_line_status, ingest_arrivals] >> dbt_refresh_staging

# ---------------------------------------------------------------------------
# DAG 2: transform — every hour
# Rebuilds the 5 historical mart tables (incremental) and runs schema tests.
# ---------------------------------------------------------------------------
with DAG(
    dag_id="tfl_transform",
    description="Incremental dbt mart rebuild + schema tests (hourly).",
    schedule="0 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=_default_args,
    tags=["tfl", "portfolio"],
    on_success_callback=on_success,
    on_failure_callback=on_failure,
) as transform_dag:

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && dbt run -s marts {DBT_FLAGS}"
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && dbt test {DBT_FLAGS}"
        ),
    )

    dbt_run >> dbt_test
