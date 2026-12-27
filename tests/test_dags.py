"""Loads the DAG file with a real Airflow. Skipped where Airflow is not installed."""

import runpy
from pathlib import Path

import pytest

pytest.importorskip("airflow.sdk")

REPO = Path(__file__).parent.parent


@pytest.fixture(scope="module")
def dags() -> dict:
    from airflow.sdk import DAG

    module = runpy.run_path(str(REPO / "dags" / "tfl_dag.py"))
    return {v.dag_id: v for v in module.values() if isinstance(v, DAG)}


def test_dag_structure(dags):
    assert set(dags) == {"tfl_ingest", "tfl_transform"}
    ingest = dags["tfl_ingest"].task_dict
    assert ingest["dbt_staging_snapshot"].upstream_task_ids == {
        "ingest_line_status",
        "ingest_arrivals",
    }
    for dag in dags.values():
        # Each task must reach notify_failure, or its failure is not reported.
        assert dag.task_dict["notify_failure"].upstream_task_ids == set(dag.task_ids) - {
            "notify_failure"
        }
        assert dag.task_dict["notify_failure"].retries == 0


def test_pods_fit_the_cluster(dags, monkeypatch):
    """The pod must pass the restricted-v2 SCC and must not carry a secret in its spec."""
    from airflow.providers.cncf.kubernetes.hooks.kubernetes import KubernetesHook

    monkeypatch.setattr(KubernetesHook, "is_in_cluster", True)
    for dag in dags.values():
        for task in dag.tasks:
            spec = task.build_pod_request_obj().spec
            container = spec.containers[0]
            assert container.security_context.run_as_non_root
            assert container.security_context.capabilities.drop == ["ALL"]
            assert spec.automount_service_account_token is False
            assert container.resources.limits["memory"]
            assert not any("PASSWORD" in e.name or "KEY" in e.name for e in container.env)
