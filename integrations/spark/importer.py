"""Spark metadata synchronization into the unified Konan Neo4j graph."""

from __future__ import annotations

import logging
from typing import Any

from neo4j import Driver

from ingestion.unified_graph import write_spark_bundle
from integrations.openlineage.registry import IntegrationRegistry, OpenLineageEventStore, status_to_dict
from integrations.spark.client import SparkClient, SparkClientError, SparkConfig
from integrations.spark.parser import merge_spark_openlineage, parse_spark_cluster_bundle

logger = logging.getLogger(__name__)


def get_spark_status(
    config: SparkConfig | None = None,
    registry: IntegrationRegistry | None = None,
) -> dict[str, Any]:
    """Check Spark Master / History Server connectivity safely."""
    cfg = config or SparkConfig.from_env()
    reg = registry or IntegrationRegistry()
    saved = status_to_dict(reg.get("spark"))
    client = SparkClient(cfg)

    connected = False
    live_error: str | None = None
    master_info: dict[str, Any] = {}
    if cfg.master_ui_url:
        try:
            data = client.master_status()
            connected = True
            master_info = {
                "workers": len(data.get("workers") or []),
                "alive_workers": sum(1 for w in (data.get("workers") or []) if w.get("state") == "ALIVE"),
                "active_apps": len(data.get("activeapps") or []),
                "completed_apps": len(data.get("completedapps") or []),
            }
        except SparkClientError as exc:
            live_error = str(exc)
    elif cfg.history_url:
        try:
            apps = client.history_applications(limit=5)
            connected = True
            master_info = {"history_apps_sampled": len(apps)}
        except SparkClientError as exc:
            live_error = str(exc)
    else:
        live_error = "SPARK_MASTER_UI_URL is not configured."

    return {
        **saved,
        "name": "spark",
        "configured": cfg.configured,
        "endpoint": cfg.primary_endpoint,
        "connected": connected,
        "live_error": live_error,
        "cluster": master_info,
    }


def sync_spark(
    driver: Driver,
    *,
    config: SparkConfig | None = None,
    event_store: OpenLineageEventStore | None = None,
    registry: IntegrationRegistry | None = None,
) -> dict[str, Any]:
    """Collect Spark cluster/history metadata + OpenLineage Spark events and merge into Neo4j."""
    cfg = config or SparkConfig.from_env()
    store = event_store or OpenLineageEventStore()
    reg = registry or IntegrationRegistry()
    client = SparkClient(cfg)

    master_json: dict[str, Any] | None = None
    history_apps: list[dict[str, Any]] = []
    history_jobs: dict[str, list[dict[str, Any]]] = {}
    rest_connected = False
    rest_error: str | None = None
    warnings: list[str] = []

    if cfg.master_ui_url:
        try:
            master_json = client.master_status()
            rest_connected = True
        except SparkClientError as exc:
            rest_error = str(exc)
            logger.warning("Spark Master REST sync skipped: %s", exc)

    if cfg.history_url:
        try:
            history_apps = client.history_applications()
            rest_connected = True
            for app in history_apps[:25]:
                app_id = str(app.get("id") or "")
                if app_id:
                    try:
                        history_jobs[app_id] = client.history_jobs(app_id)
                    except SparkClientError as exc:
                        warnings.append(f"jobs:{app_id}: {exc}")
        except SparkClientError as exc:
            if not rest_connected:
                rest_error = str(exc)
            warnings.append(f"history: {exc}")

    ol_events = store.read_events(platform="spark")
    bundle = parse_spark_cluster_bundle(master_json, history_apps, history_jobs)
    bundle = merge_spark_openlineage(bundle, ol_events)
    warnings.extend(bundle.warnings)

    counts = {
        "applications": len(bundle.applications),
        "jobs": len(bundle.jobs),
        "dataset_edges": len(bundle.dataset_edges),
    }

    if bundle.applications or bundle.jobs or bundle.dataset_edges:
        write_spark_bundle(driver, bundle)

    if not rest_connected and not ol_events:
        reg.record_sync(
            "spark",
            configured=cfg.configured,
            connected=False,
            endpoint=cfg.primary_endpoint,
            counts=counts,
            error=rest_error,
        )
        return {
            "connected": False,
            "endpoint": cfg.primary_endpoint,
            "applications_count": 0,
            "jobs_count": 0,
            "dataset_edges_count": 0,
            "openlineage_events_count": 0,
            "error": rest_error,
            "warnings": warnings,
        }

    reg.record_sync(
        "spark",
        configured=cfg.configured,
        connected=rest_connected,
        endpoint=cfg.primary_endpoint,
        counts=counts,
        error=rest_error if not rest_connected else None,
    )
    return {
        "connected": rest_connected,
        "endpoint": cfg.primary_endpoint,
        "applications_count": len(bundle.applications),
        "jobs_count": len(bundle.jobs),
        "dataset_edges_count": len(bundle.dataset_edges),
        "openlineage_events_count": len(ol_events),
        "error": rest_error,
        "warnings": sorted(set(warnings)),
    }
