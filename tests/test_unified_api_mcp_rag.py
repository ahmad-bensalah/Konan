"""Unit tests for Konan unified API routes, GraphRAG execution context, and read-only MCP tools."""

import asyncio

from fastapi.testclient import TestClient

from api.app import app
from graphrag.retriever import _execution_facts
from mcp_server import tools


class _FakeDriver:
    def verify_connectivity(self):
        return None

    def execute_query(self, query: str, **params):
        class _R:
            records = []

        if "RETURN pipelines" in query:
            _R.records = [
                {
                    "pipelines": 1,
                    "tasks": 3,
                    "pipeline_runs": 2,
                    "failed_runs": 1,
                    "spark_applications": 1,
                    "spark_jobs": 1,
                    "failed_spark_jobs": 0,
                    "datasets": 2,
                    "lineage_edges": 5,
                }
            ]
        elif "RETURN models, sources" in query:
            _R.records = [
                {
                    "models": 5,
                    "sources": 3,
                    "columns": 20,
                    "pii_columns": 2,
                    "tests": 10,
                    "dashboards": 2,
                    "metrics": 3,
                    "column_flows": 12,
                    "ai_described": 20,
                }
            ]
        elif "PipelineRun" in query and "dag_runs" not in query and "MATCH (p:Pipeline)-[:HAS_RUN]" in query:
            _R.records = [
                {
                    "dag": "konan_ecommerce_pipeline",
                    "run_id": "manual__1",
                    "status": "failed",
                    "start_time": "2026-11-01T10:00:00Z",
                    "end_time": "2026-11-01T10:02:00Z",
                    "error": "Spark timeout",
                }
            ]
        elif "MATCH (p:Pipeline)" in query and "RETURN count(p) AS total" in query or "MATCH (a:SparkApplication)" in query and "RETURN count(a) AS total" in query:
            _R.records = [{"total": 1}]
        return _R()


def test_integrations_and_overview_routes_without_secrets(monkeypatch, tmp_path):
    monkeypatch.setattr(tools, "driver", lambda: _FakeDriver())
    monkeypatch.setenv("AIRFLOW_BASE_URL", "http://127.0.0.1:19999")
    monkeypatch.setenv("AIRFLOW_PASSWORD", "super-secret-password")
    monkeypatch.setenv("SPARK_MASTER_UI_URL", "http://127.0.0.1:19998")
    monkeypatch.setenv("KONAN_INTEGRATIONS_STATE", str(tmp_path / "state.json"))

    client = TestClient(app)
    r_int = client.get("/api/integrations")
    assert r_int.status_code == 200
    body = r_int.json()
    assert set(body) == {"airflow", "spark", "dbt"}
    assert "super-secret-password" not in r_int.text

    r_ov = client.get("/api/overview")
    assert r_ov.status_code == 200
    ov = r_ov.json()
    assert ov["pipelines"] == 1 and ov["recent_failures"] == 1 and ov["models"] == 5


def test_openlineage_http_endpoint_rejects_invalid_and_ingests_valid(monkeypatch, tmp_path):
    monkeypatch.setattr(tools, "driver", lambda: _FakeDriver())
    monkeypatch.setenv("OPENLINEAGE_EVENTS_DIR", str(tmp_path / "ol"))
    client = TestClient(app)

    bad = client.post("/api/openlineage/events", json={"not": "an event"})
    assert bad.status_code == 400

    good_event = {
        "eventType": "COMPLETE",
        "eventTime": "2026-11-01T10:00:00Z",
        "run": {"runId": "r-http-1", "facets": {"airflow": {}}},
        "job": {"namespace": "airflow-local", "name": "konan_ecommerce_pipeline.validate_raw_sources"},
    }
    ok1 = client.post("/api/openlineage/events", json=good_event)
    assert ok1.status_code == 200 and ok1.json()["ingested"] == 1
    ok2 = client.post("/api/openlineage/events", json=good_event)
    assert ok2.status_code == 200 and ok2.json()["duplicates_skipped"] == 1


def test_execution_facts_formats_failures_for_graphrag():
    text = _execution_facts(_FakeDriver())  # type: ignore[arg-type]
    assert "konan_ecommerce_pipeline" in text
    assert "failed" in text
    assert "Spark timeout" in text


def test_mcp_server_exposes_all_read_only_tools_with_konan_branding():
    from mcp import Client

    from mcp_server.server import server

    async def scenario():
        async with Client(server) as c:
            tool_list = (await c.list_tools()).tools
            names = {t.name for t in tool_list}
            assert {
                "search_tables",
                "get_lineage",
                "impact_analysis",
                "explain_column",
                "find_pii",
                "run_sql",
                "search_pipelines",
                "get_airflow_dag",
                "get_spark_application",
                "get_pipeline_runs",
                "get_cross_platform_lineage",
            } <= names
            assert all(t.annotations and t.annotations.read_only_hint is True for t in tool_list)

    asyncio.run(scenario())
