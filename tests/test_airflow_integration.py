"""Unit tests for the Apache Airflow integration (no live Airflow server required)."""

from integrations.airflow.client import AirflowConfig
from integrations.airflow.importer import get_airflow_status, sync_airflow
from integrations.airflow.parser import merge_airflow_openlineage, parse_airflow_rest_bundle
from integrations.openlineage.normalizer import normalize_event
from integrations.openlineage.registry import IntegrationRegistry, OpenLineageEventStore


def test_parse_airflow_rest_preserves_task_deps_without_fabricating_data_lineage():
    dags = [
        {
            "dag_id": "konan_ecommerce_pipeline",
            "description": "End-to-end demo DAG",
            "schedule_interval": {"value": "@daily"},
            "is_paused": False,
            "is_active": True,
            "owners": ["airflow"],
            "tags": [{"name": "demo"}],
        }
    ]
    tasks = {
        "konan_ecommerce_pipeline": [
            {
                "task_id": "validate_raw_sources",
                "class_ref": {"class_name": "PythonOperator"},
                "downstream_task_ids": ["spark_enrich_orders"],
            },
            {
                "task_id": "spark_enrich_orders",
                "class_ref": {"class_name": "BashOperator"},
                "downstream_task_ids": ["dbt_build_jaffle_shop"],
            },
            {
                "task_id": "dbt_build_jaffle_shop",
                "class_ref": {"class_name": "PythonOperator"},
                "downstream_task_ids": [],
            },
        ]
    }
    runs = {
        "konan_ecommerce_pipeline": [
            {
                "dag_run_id": "manual__2026-11-01",
                "state": "failed",
                "logical_date": "2026-11-01T00:00:00Z",
                "start_date": "2026-11-01T00:00:10Z",
                "end_date": "2026-11-01T00:01:10Z",
            }
        ]
    }

    bundle = parse_airflow_rest_bundle(dags, tasks, runs)
    assert len(bundle.dags) == 1
    assert len(bundle.tasks) == 3
    assert len(bundle.dependencies) == 2
    assert bundle.runs[0].status == "failed"
    assert bundle.runs[0].duration_ms == 60000
    # Task dependencies alone must NEVER synthesize dataset edges!
    assert bundle.dataset_edges == []


def test_merge_airflow_openlineage_handles_out_of_order_and_datasets():
    bundle = parse_airflow_rest_bundle([], {}, {})
    # COMPLETE arrives BEFORE START (out-of-order)
    complete_ev = normalize_event(
        {
            "eventType": "COMPLETE",
            "eventTime": "2026-11-01T01:05:00Z",
            "run": {"runId": "r1", "facets": {"airflow": {}}},
            "job": {"namespace": "airflow-local", "name": "dag_a.load_orders"},
            "inputs": [{"namespace": "file://local", "name": "/data/raw_orders.csv"}],
            "outputs": [{"namespace": "duckdb://local/jaffle_shop", "name": "main.raw_orders"}],
        }
    )
    start_ev = normalize_event(
        {
            "eventType": "START",
            "eventTime": "2026-11-01T01:00:00Z",
            "run": {"runId": "r1", "facets": {"airflow": {}}},
            "job": {"namespace": "airflow-local", "name": "dag_a.load_orders"},
        }
    )
    bundle = merge_airflow_openlineage(bundle, [complete_ev, start_ev])
    assert len(bundle.runs) == 1
    assert bundle.runs[0].status == "success"  # COMPLETE preserved over START
    assert bundle.runs[0].duration_ms == 300000
    assert len(bundle.dataset_edges) == 2


def test_airflow_unreachable_is_isolated(tmp_path):
    cfg = AirflowConfig(base_url="http://127.0.0.1:19999", timeout_seconds=0.2)
    reg = IntegrationRegistry(state_file=tmp_path / "state.json")
    store = OpenLineageEventStore(events_dir=tmp_path / "ol")
    status = get_airflow_status(config=cfg, registry=reg)
    assert status["connected"] is False
    assert status["live_error"] is not None

    # sync_airflow does not raise even when Airflow is offline
    res = sync_airflow(driver=None, config=cfg, event_store=store, registry=reg)  # type: ignore[arg-type]
    assert res.connected is False
    assert res.error is not None
