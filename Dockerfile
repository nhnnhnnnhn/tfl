FROM apache/airflow:2.10.5

USER airflow

# dbt lives in its own virtualenv so its dependencies cannot clash with Airflow's.
COPY requirements-dbt.txt /tmp/requirements-dbt.txt
RUN python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt \
    && ln -s /home/airflow/dbt-venv/bin/dbt /home/airflow/.local/bin/dbt

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# src/, dags/ and tfl_staging/ are bind-mounted at runtime (see docker-compose.yml)
# so no COPY is needed for project code. dbt reads tfl_staging/profiles.yml.
