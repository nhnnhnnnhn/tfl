# The image of every TfL task: ingestion code plus dbt. It holds no Airflow; the DAG runs it
# with KubernetesPodOperator. OpenShift starts it with a random UID, so nothing here may
# depend on a user name or write outside /tmp.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HOME=/tmp \
    DBT_PROFILES_DIR=/opt/tfl/tfl_staging \
    DBT_TARGET=prod \
    DBT_TARGET_PATH=/tmp/dbt-target \
    DBT_LOG_PATH=/tmp/dbt-logs \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false

WORKDIR /opt/tfl

COPY requirements.txt requirements-dbt.txt ./
RUN pip install --no-cache-dir -r requirements.txt \
    && python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/pip install --no-cache-dir -r requirements-dbt.txt \
    && ln -s /opt/dbt-venv/bin/dbt /usr/local/bin/dbt

COPY src/ src/
COPY sql/ sql/
COPY tfl_staging/ tfl_staging/

USER 1001
