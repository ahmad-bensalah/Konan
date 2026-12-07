"""Unit tests for the Apache Spark integration (no live Spark cluster required)."""

from integrations.openlineage.normalizer import normalize_event
from integrations.openlineage.registry import IntegrationRegistry, OpenLineageEventStore
from integrations.spark.client import SparkConfig
from integrations.spark.importer import get_spark_status, sync_spark
from integrations.spark.parser import merge_spark_openlineage, parse_spark_cluster_bundle


def test_parse_spark_cluster_and_history():
    master_json = {
        "url": "spark://spark-master:7077",
        "activeapps": [],
        "completedapps": [
            {"id": "app-20261101-0001", "name": "konan_spark_orders_enrichment", "state": "FINISHED", "starttime": 1762000000000, "duration": 4200}
        ],
    }
    bundle = parse_spark_cluster_bundle(master_json=master_json)
    assert len(bundle.applications) == 1
    assert bundle.applications[0].status == "success"
    assert bundle.applications[0].duration_ms == 4200


def test_merge_spark_openlineage_extracts_datasets_and_airflow_parent():
    bundle = parse_spark_cluster_bundle()
    ev_fail = normalize_event(
        {
            "eventType": "FAIL",
            "eventTime": "2026-11-01T10:02:00Z",
            "run": {
                "runId": "spark-run-9",
                "facets": {
                    "processing_engine": {"name": "spark", "version": "3.5.3"},
                    "errorMessage": {"message": "Input file corrupted"},
                    "parent": {
                        "run": {"runId": "af-run-1"},
                        "job": {"namespace": "airflow-local", "name": "konan_ecommerce_pipeline.spark_enrich_orders"},
                    },
                },
            },
            "job": {
                "namespace": "spark://spark-master:7077",
                "name": "konan_spark_orders_enrichment.enrich_orders",
                "facets": {"spark_properties": {"spark.app.name": "konan_spark_orders_enrichment"}},
            },
            "inputs": [{"namespace": "file://local", "name": "/data/raw_orders_events.csv"}],
            "outputs": [{"namespace": "duckdb://local/jaffle_shop", "name": "main.raw_orders"}],
        }
    )
    bundle = merge_spark_openlineage(bundle, [ev_fail])
    assert len(bundle.applications) == 1
    assert bundle.applications[0].status == "failed"
    assert bundle.applications[0].parent_airflow_task_id == "airflow:task:konan_ecommerce_pipeline.spark_enrich_orders"
    assert len(bundle.jobs) == 1
    assert bundle.jobs[0].error_message == "Input file corrupted"
    assert len(bundle.dataset_edges) == 2


def test_spark_unreachable_is_isolated(tmp_path):
    cfg = SparkConfig(master_ui_url="http://127.0.0.1:19998", timeout_seconds=0.2)
    reg = IntegrationRegistry(state_file=tmp_path / "state.json")
    store = OpenLineageEventStore(events_dir=tmp_path / "ol")
    status = get_spark_status(config=cfg, registry=reg)
    assert status["connected"] is False
    res = sync_spark(driver=None, config=cfg, event_store=store, registry=reg)  # type: ignore[arg-type]
    assert res["connected"] is False
    assert res["error"] is not None
