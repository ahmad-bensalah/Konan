"""Airflow metadata synchronization into the unified Konan Neo4j graph."""

from __future__ import annotations

import logging
from typing import Any

from neo4j import Driver

from ingestion.unified_graph import write_airflow_bundle
from integrations.airflow.client import AirflowClient, AirflowClientError, AirflowConfig
from integrations.airflow.models import AirflowMetadataBundle, AirflowSyncResult
from integrations.airflow.parser import merge_airflow_openlineage, parse_airflow_rest_bundle
from integrations.openlineage.registry import IntegrationRegistry, OpenLineageEventStore, status_to_dict

logger = logging.getLogger(__name__)


def get_airflow_status(
    config: AirflowConfig | None = None,
    registry: IntegrationRegistry | None = None,
) -> dict[str, Any]:
    """Check Airflow connectivity safely without exposing credentials."""
    cfg = config or AirflowConfig.from_env()
    reg = registry or IntegrationRegistry()
    saved = status_to_dict(reg.get("airflow"))
    client = AirflowClient(cfg)
    live_healthy = False
    live_error: str | None = None
    if cfg.configured:
        try:
            health = client.health()
            sched = (health.get("scheduler") or {}).get("status", "")
            meta = (health.get("metadatabase") or {}).get("status", "")
            live_healthy = sched == "healthy" or meta == "healthy" or bool(health)
        except AirflowClientError as exc:
            live_error = str(exc)
    else:
        live_error = "AIRFLOW_BASE_URL is not configured."

    return {
        **saved,
        "name": "airflow",
        "configured": cfg.configured,
        "endpoint": cfg.base_url,
        "connected": live_healthy,
        "live_error": live_error,
    }


def sync_airflow(
    driver: Driver,
    *,
    config: AirflowConfig | None = None,
    event_store: OpenLineageEventStore | None = None,
    registry: IntegrationRegistry | None = None,
    dag_limit: int = 100,
    runs_per_dag: int = 20,
) -> AirflowSyncResult:
    """Collect Airflow REST metadata + Airflow OpenLineage events and merge into Neo4j."""
    cfg = config or AirflowConfig.from_env()
    store = event_store or OpenLineageEventStore()
    reg = registry or IntegrationRegistry()
    client = AirflowClient(cfg)

    dags_payload: list[dict[str, Any]] = []
    tasks_by_dag: dict[str, list[dict[str, Any]]] = {}
    runs_by_dag: dict[str, list[dict[str, Any]]] = {}
    ti_by_dag_run: dict[tuple[str, str], list[dict[str, Any]]] = {}
    rest_connected = False
    rest_error: str | None = None
    warnings: list[str] = []

    if cfg.configured:
        try:
            dags_payload = client.list_dags(limit=dag_limit)
            rest_connected = True
            for raw_dag in dags_payload:
                dag_id = str(raw_dag.get("dag_id") or "").strip()
                if not dag_id:
                    continue
                try:
                    tasks_by_dag[dag_id] = client.list_tasks(dag_id)
                except AirflowClientError as exc:
                    warnings.append(f"tasks:{dag_id}: {exc}")
                try:
                    runs = client.list_dag_runs(dag_id, limit=runs_per_dag)
                    runs_by_dag[dag_id] = runs
                    for run in runs[:5]:
                        run_id = str(run.get("dag_run_id") or "")
                        if run_id:
                            try:
                                ti_by_dag_run[(dag_id, run_id)] = client.list_task_instances(dag_id, run_id)
                            except AirflowClientError as exc:
                                warnings.append(f"taskInstances:{dag_id}/{run_id}: {exc}")
                except AirflowClientError as exc:
                    warnings.append(f"runs:{dag_id}: {exc}")
        except AirflowClientError as exc:
            rest_error = str(exc)
            logger.warning("Airflow REST sync skipped: %s", exc)
    else:
        rest_error = "AIRFLOW_BASE_URL is not configured."

    ol_events = store.read_events(platform="airflow")
    bundle: AirflowMetadataBundle = parse_airflow_rest_bundle(
        dags_payload, tasks_by_dag, runs_by_dag, ti_by_dag_run
    )
    bundle = merge_airflow_openlineage(bundle, ol_events)
    warnings.extend(bundle.warnings)

    counts = {"dags": len(bundle.dags), "tasks": len(bundle.tasks), "runs": len(bundle.runs), "dataset_edges": len(bundle.dataset_edges)}

    if bundle.dags or bundle.tasks or bundle.runs or bundle.dataset_edges:
        write_airflow_bundle(driver, bundle)

    if not rest_connected and not ol_events:
        reg.record_sync(
            "airflow",
            configured=cfg.configured,
            connected=False,
            endpoint=cfg.base_url,
            counts=counts,
            error=rest_error,
        )
        return AirflowSyncResult(
            connected=False,
            endpoint=cfg.base_url,
            error=rest_error,
            warnings=warnings,
        )

    reg.record_sync(
        "airflow",
        configured=cfg.configured,
        connected=rest_connected,
        endpoint=cfg.base_url,
        counts=counts,
        error=rest_error if not rest_connected else None,
    )
    return AirflowSyncResult(
        connected=rest_connected,
        endpoint=cfg.base_url,
        dags_count=len(bundle.dags),
        tasks_count=len(bundle.tasks),
        runs_count=len(bundle.runs),
        dataset_edges_count=len(bundle.dataset_edges),
        openlineage_events_count=len(ol_events),
        error=rest_error,
        warnings=sorted(set(warnings)),
    )
