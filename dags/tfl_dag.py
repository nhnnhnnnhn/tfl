"""
TfL data pipeline, two DAGs for Airflow 3. Every task is one pod of the `tfl` image.

  tfl_ingest    — every 15 minutes: TfL API → raw tables, then update the staging
                  tables and record line status changes in the snapshot. The view-based
                  marts (current status, incoming trains, station disruption) read
                  staging, so they are fresh after each run.

  tfl_transform — hourly, at :10 so it does not start together with an ingest run:
                  check that raw data is fresh, then build and test the other marts.

The hosted Airflow reads DAGs from the data-platform repository: this file is developed and
tested in the tfl repository and copied there, so it must not import anything from it.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import DAG
from kubernetes.client import models as k8s

NAMESPACE = "data-platform-airflow"
IMAGE = f"image-registry.openshift-image-registry.svc:5000/{NAMESPACE}/tfl:latest"
# Holds TFL_APP_KEY, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD and, optionally, TELEGRAM_*.
SECRET = "tfl-credentials"

DEFAULT_ARGS = {
    "owner": "tfl",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "execution_timeout": timedelta(minutes=12),
}


def tfl_pod(task_id: str, command: str, **kwargs) -> KubernetesPodOperator:
    """One shell command in the tfl image, as a pod that the restricted-v2 SCC accepts."""
    return KubernetesPodOperator(
        task_id=task_id,
        name=f"tfl-{task_id.replace('_', '-')}",
        namespace=NAMESPACE,
        image=IMAGE,
        image_pull_policy="Always",
        cmds=["sh", "-ec"],
        arguments=[command],
        env_from=[k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name=SECRET))],
        env_vars={
            "CLICKHOUSE_HOST": "clickhouse-analytics.data-platform-clickhouse.svc",
            "CLICKHOUSE_PORT": "8123",
            "CLICKHOUSE_SECURE": "false",
        },
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "100m", "memory": "256Mi"},
            limits={"cpu": "1", "memory": "768Mi"},
        ),
        container_security_context=k8s.V1SecurityContext(
            allow_privilege_escalation=False,
            capabilities=k8s.V1Capabilities(drop=["ALL"]),
            run_as_non_root=True,
            seccomp_profile=k8s.V1SeccompProfile(type="RuntimeDefault"),
        ),
        automount_service_account_token=False,
        labels={"app.kubernetes.io/name": "tfl"},
        startup_timeout_seconds=300,
        **kwargs,
    )


def notify_failure() -> KubernetesPodOperator:
    """Send a Telegram message when any task fails.

    It is the last task, so it decides the state of the run: the command always exits 1,
    otherwise a successful message would turn a failed run green.
    """
    return tfl_pod(
        "notify_failure",
        "python src/main.py notify-failure --dag '{{ dag.dag_id }}' --run '{{ run_id }}'",
        trigger_rule="one_failed",
        retries=0,
    )


with DAG(
    dag_id="tfl_ingest",
    description="Fetch TfL API → raw + refresh staging tables.",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["tfl"],
) as ingest_dag:
    ingest = [
        tfl_pod("ingest_line_status", "python src/main.py line-status"),
        tfl_pod("ingest_arrivals", "python src/main.py arrivals"),
    ]
    # The snapshot reads the rows that the staging run has just added.
    refresh = tfl_pod(
        "dbt_staging_snapshot", "cd tfl_staging && dbt run -s staging && dbt snapshot"
    )
    ingest >> refresh
    [*ingest, refresh] >> notify_failure()


with DAG(
    dag_id="tfl_transform",
    description="Freshness check, then incremental dbt mart build + tests (hourly).",
    schedule="10 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["tfl"],
) as transform_dag:
    freshness = tfl_pod("dbt_source_freshness", "cd tfl_staging && dbt source freshness")
    # `build` tests each model before the models that depend on it. Unit tests run in CI.
    build = tfl_pod(
        "dbt_build",
        "cd tfl_staging && dbt build -s intermediate marts --exclude-resource-type unit_test",
    )
    freshness >> build
    [freshness, build] >> notify_failure()
