#!/usr/bin/env bash
# scripts/entrypoint.sh
#
# Runs before every Airflow process (webserver, scheduler, init).
# Generates dbt profiles.yml from container environment variables so that
# credentials never need to be committed to git.
#
# DBT_PROFILES_DIR is set in docker-compose.yml; dbt reads profiles.yml
# from that directory automatically.

set -euo pipefail

PROFILES_FILE="${DBT_PROFILES_DIR}/profiles.yml"

mkdir -p "${DBT_PROFILES_DIR}"

cat > "${PROFILES_FILE}" <<EOF
tfl_staging:
  target: dev
  outputs:
    dev:
      type: postgres
      host: ${POSTGRES_HOST}
      port: ${POSTGRES_PORT}
      dbname: ${POSTGRES_DB}
      user: ${POSTGRES_USER}
      password: ${POSTGRES_PASSWORD}
      schema: staging
      threads: 4
EOF

echo "[entrypoint] dbt profiles.yml written to ${PROFILES_FILE}"

exec "$@"
