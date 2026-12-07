"""Tests for OpenLineage event normalization, deduplication, and incomplete facets."""

from integrations.openlineage.normalizer import normalize_event, parse_openlineage_payload
from integrations.openlineage.registry import OpenLineageEventStore


def _sample_spark_event(event_type: str = "COMPLETE", event_time: str = "2026-11-01T10:05:00Z") -> dict:
    return {
        "eventType": event_type,
        "eventTime": event_time,
        "run": {
            "runId": "run-spark-123",
            "facets": {
                "processing_engine": {"name": "spark", "version": "3.5.3"},
                "parent": {
                    "run": {"runId": "airflow-run-1"},
                    "job": {"namespace": "airflow-local", "name": "konan_ecommerce_pipeline.spark_enrich_orders"},
                },
            },
        },
        "job": {
            "namespace": "spark://spark-master:7077",
            "name": "konan_spark_orders_enrichment.enrich_orders",
            "facets": {
                "spark_properties": {"spark.app.name": "konan_spark_orders_enrichment"},
            },
        },
        "inputs": [{"namespace": "file://local", "name": "/opt/konan/demo/data/raw_orders_events.csv"}],
        "outputs": [{"namespace": "duckdb://local/jaffle_shop", "name": "main.raw_orders"}],
    }


def test_normalize_incomplete_facets_safely():
    raw = {
        "run": {"runId": "r-minimal"},
        "job": {"namespace": "airflow-local", "name": "daily_etl.extract"},
    }
    ev = normalize_event(raw)
    assert ev.platform == "airflow"
    assert ev.job.dag_id == "daily_etl"
    assert ev.job.task_id == "extract"
    assert ev.run.status == "unknown"
    assert "missing_event_time" in ev.warnings
    assert ev.inputs == [] and ev.outputs == []


def test_parse_batch_and_detect_platforms():
    events = parse_openlineage_payload([
        _sample_spark_event(),
        {
            "eventType": "START",
            "eventTime": "2026-11-01T10:00:00Z",
            "run": {"runId": "af-1", "facets": {"airflow": {}}},
            "job": {"namespace": "airflow-local", "name": "konan_ecommerce_pipeline.validate_raw_sources"},
        },
    ])
    assert [e.platform for e in events] == ["spark", "airflow"]
    assert events[0].job.parent_job_name == "konan_ecommerce_pipeline.spark_enrich_orders"


def test_event_store_deduplicates_replayed_events(tmp_path):
    store = OpenLineageEventStore(events_dir=tmp_path)
    ev = _sample_spark_event()
    first, dup1 = store.append_raw([ev])
    second, dup2 = store.append_raw([ev])
    assert len(first) == 1 and dup1 == 0
    assert len(second) == 0 and dup2 == 1
    assert len(store.read_events(platform="spark")) == 1
