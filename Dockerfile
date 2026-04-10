FROM apache/airflow:2.10.5

# Install dbt-snowflake (pins dbt-core==1.11.8 transitively) then the
# project's ingestion dependencies in a separate layer so a requirements.txt
# change doesn't bust the dbt cache.
USER airflow

RUN pip install --no-cache-dir dbt-snowflake

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Directory where entrypoint.sh writes the generated profiles.yml at startup.
RUN mkdir -p /opt/airflow/.dbt

# Entrypoint script — generates dbt profiles.yml from env vars, then exec's
# the Airflow command passed by docker-compose (webserver, scheduler, etc.).
COPY scripts/entrypoint.sh /opt/airflow/scripts/entrypoint.sh
RUN chmod +x /opt/airflow/scripts/entrypoint.sh

# src/ and tfl_staging/ are bind-mounted at runtime (see docker-compose.yml)
# so no COPY is needed for project code.
