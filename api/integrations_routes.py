"""FastAPI routes for Airflow, Spark, OpenLineage ingestion, and pipeline executions."""

from __future__ import annotations

import logging
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Body, Depends, HTTPException, Query

from api import importer
from api.auth import require_api_key
from ingestion.unified_graph import ensure_unified_schema, write_openlineage_events
from integrations.airflow.importer import get_airflow_status, sync_airflow
from integrations.openlineage.normalizer import parse_openlineage_payload
from integrations.openlineage.registry import IntegrationRegistry, OpenLineageEventStore, status_to_dict
from integrations.spark.importer import get_spark_status, sync_spark
from mcp_server import tools

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api", tags=["integrations"])


def _q(query: str, **params: Any) -> list[dict[str, Any]]:
    return [dict(r) for r in tools.driver().execute_query(query, **params).records]


@router.get("/integrations")
def list_integrations() -> dict[str, Any]:
    """Return connection and sync status for Airflow, Spark, and dbt (no secrets exposed)."""
    reg = IntegrationRegistry()
    dbt_saved = status_to_dict(reg.get("dbt"))
    current = importer.current_project()
    dbt_info = {
        **dbt_saved,
        "name": "dbt",
        "configured": current is not None or bool(dbt_saved.get("endpoint")),
        "connected": current is not None,
        "endpoint": (current or {}).get("target") or dbt_saved.get("endpoint") or "",
        "project": current,
    }
    return {
        "airflow": get_airflow_status(registry=reg),
        "spark": get_spark_status(registry=reg),
        "dbt": dbt_info,
    }


@router.get("/integrations/airflow/status")
def airflow_status() -> dict[str, Any]:
    return get_airflow_status()


@router.get("/integrations/spark/status")
def spark_status() -> dict[str, Any]:
    return get_spark_status()


@router.post("/integrations/airflow/sync", dependencies=[Depends(require_api_key)])
def trigger_airflow_sync() -> dict[str, Any]:
    result = sync_airflow(tools.driver())
    return {
        "integration": "airflow",
        "connected": result.connected,
        "endpoint": result.endpoint,
        "dags_count": result.dags_count,
        "tasks_count": result.tasks_count,
        "runs_count": result.runs_count,
        "dataset_edges_count": result.dataset_edges_count,
        "openlineage_events_count": result.openlineage_events_count,
        "error": result.error,
        "warnings": result.warnings,
    }


@router.post("/integrations/spark/sync", dependencies=[Depends(require_api_key)])
def trigger_spark_sync() -> dict[str, Any]:
    result = sync_spark(tools.driver())
    return {"integration": "spark", **result}


@router.post("/openlineage/events", dependencies=[Depends(require_api_key)])
def ingest_openlineage_events(
    payload: Annotated[dict[str, Any] | list[dict[str, Any]], Body()],
) -> dict[str, Any]:
    """Receive OpenLineage RunEvents from Airflow or Spark, store idempotently, and update Neo4j."""
    raw_list = payload if isinstance(payload, list) else [payload]
    if len(raw_list) > 500:
        raise HTTPException(status_code=400, detail="Batch too large (maximum 500 events per request).")
    try:
        # Validate shape up front before mutating spool/graph
        parse_openlineage_payload(raw_list)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Invalid OpenLineage event payload: {exc}") from exc

    store = OpenLineageEventStore()
    new_events, duplicates = store.append_raw(raw_list)
    written: dict[str, Any] = {}
    if new_events:
        written = write_openlineage_events(tools.driver(), new_events)
    return {
        "received": len(raw_list),
        "ingested": len(new_events),
        "duplicates_skipped": duplicates,
        "written": written,
    }


@router.get("/airflow/dags")
def list_airflow_dags(
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> dict[str, Any]:
    ensure_unified_schema(tools.driver())
    rows = _q(
        """
        MATCH (p:Pipeline)
        OPTIONAL MATCH (p)-[:CONTAINS_TASK]->(t:Task)
        OPTIONAL MATCH (p)-[:HAS_RUN]->(r:PipelineRun)
        WITH p, count(DISTINCT t) AS task_count,
             collect(DISTINCT {status: r.status, time: coalesce(r.start_time, r.execution_date)}) AS runs
        RETURN p.dag_id AS dag_id, p.name AS name, p.description AS description,
               p.schedule AS schedule, p.is_paused AS is_paused, p.owners AS owners,
               p.tags AS tags, task_count, size(runs) AS run_count
        ORDER BY dag_id
        SKIP $offset LIMIT $limit
        """,
        offset=offset,
        limit=limit,
    )
    [tot] = _q("MATCH (p:Pipeline) RETURN count(p) AS total")
    return {"dags": rows, "total": tot["total"], "limit": limit, "offset": offset}


@router.get("/airflow/dags/{dag_id}")
def get_airflow_dag_detail(dag_id: str) -> dict[str, Any]:
    return tools.get_airflow_dag(dag_id)


@router.get("/airflow/runs")
def list_airflow_runs(
    dag_id: str | None = None,
    status: str | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> dict[str, Any]:
    ensure_unified_schema(tools.driver())
    rows = _q(
        """
        MATCH (p:Pipeline)-[:HAS_RUN]->(r:PipelineRun)
        WHERE ($dag_id IS NULL OR toLower(p.dag_id) = toLower($dag_id))
          AND ($status IS NULL OR toLower(r.status) = toLower($status))
        OPTIONAL MATCH (p)-[:PRODUCES]->(ds)
        RETURN p.dag_id AS dag_id, r.run_id AS run_id, r.status AS status,
               r.execution_date AS execution_date, coalesce(r.start_time, r.execution_date) AS start_time,
               r.end_time AS end_time, r.duration_ms AS duration_ms,
               r.error_message AS error_message, r.source AS source,
               collect(DISTINCT ds.name) AS datasets
        ORDER BY start_time DESC
        SKIP $offset LIMIT $limit
        """,
        dag_id=dag_id,
        status=status,
        offset=offset,
        limit=limit,
    )
    return {"runs": rows, "limit": limit, "offset": offset}


@router.get("/spark/applications")
def list_spark_applications(
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> dict[str, Any]:
    ensure_unified_schema(tools.driver())
    rows = _q(
        """
        MATCH (a:SparkApplication)
        OPTIONAL MATCH (a)-[:CONTAINS_JOB]->(j:SparkJob)
        OPTIONAL MATCH (a)-[:CONSUMES]->(in_ds)
        OPTIONAL MATCH (a)-[:PRODUCES]->(out_ds)
        RETURN a.app_id AS app_id, a.name AS name, a.status AS status,
               a.master AS master, coalesce(a.start_time, '') AS start_time, a.end_time AS end_time,
               a.duration_ms AS duration_ms, count(DISTINCT j) AS job_count,
               collect(DISTINCT in_ds.name) AS inputs,
               collect(DISTINCT out_ds.name) AS outputs
        ORDER BY start_time DESC, name
        SKIP $offset LIMIT $limit
        """,
        offset=offset,
        limit=limit,
    )
    [tot] = _q("MATCH (a:SparkApplication) RETURN count(a) AS total")
    return {"applications": rows, "total": tot["total"], "limit": limit, "offset": offset}


@router.get("/spark/applications/{application_id}")
def get_spark_application_detail(application_id: str) -> dict[str, Any]:
    return tools.get_spark_application(application_id)


@router.get("/executions")
def list_executions(
    platform: Literal["airflow", "spark"] | None = None,
    status: str | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> dict[str, Any]:
    ensure_unified_schema(tools.driver())
    return tools.get_pipeline_runs(platform=platform, status=status, limit=limit)
