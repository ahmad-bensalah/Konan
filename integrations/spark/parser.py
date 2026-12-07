"""Parse Spark cluster/history payloads and Spark OpenLineage events."""

from __future__ import annotations

from datetime import datetime, UTC
from typing import Any

from integrations.openlineage.models import NormalizedEvent
from integrations.openlineage.normalizer import STATUS_PRIORITY
from integrations.spark.models import (
    SparkApplicationRecord,
    SparkDatasetEdge,
    SparkJobNode,
    SparkMetadataBundle,
)

_SPARK_STATUS = {
    "FINISHED": "success",
    "SUCCEEDED": "success",
    "RUNNING": "running",
    "WAITING": "running",
    "FAILED": "failed",
    "KILLED": "aborted",
    "UNKNOWN": "unknown",
}


def _epoch_ms_to_iso(ms: Any) -> str:
    if not ms:
        return ""
    try:
        val = int(ms) / 1000.0
        return datetime.fromtimestamp(val, tz=UTC).isoformat()
    except (TypeError, ValueError, OSError):
        return ""


def _parse_ts(ts: str | None) -> datetime | None:
    if not ts:
        return None
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        return None


def _duration_ms(start: str | None, end: str | None) -> int | None:
    s = _parse_ts(start)
    e = _parse_ts(end)
    if s and e:
        return max(0, int((e - s).total_seconds() * 1000))
    return None


def parse_spark_cluster_bundle(
    master_json: dict[str, Any] | None = None,
    history_apps: list[dict[str, Any]] | None = None,
    history_jobs_by_app: dict[str, list[dict[str, Any]]] | None = None,
) -> SparkMetadataBundle:
    """Parse Spark Master `/json/` and optional Spark History Server REST payloads."""
    bundle = SparkMetadataBundle()
    apps_by_id: dict[str, SparkApplicationRecord] = {}
    master_url = str((master_json or {}).get("url") or "")

    for group_key, default_status in (("activeapps", "running"), ("completedapps", "success")):
        for raw in (master_json or {}).get(group_key) or []:
            app_id = str(raw.get("id") or "").strip()
            if not app_id:
                continue
            app_name = str(raw.get("name") or app_id)
            node_id = f"spark:app:{app_name}"
            state = _SPARK_STATUS.get(str(raw.get("state") or "").upper(), default_status)
            start_iso = _epoch_ms_to_iso(raw.get("starttime"))
            dur = raw.get("duration")
            existing = apps_by_id.get(node_id)
            if existing is None or start_iso >= (existing.start_time or ""):
                apps_by_id[node_id] = SparkApplicationRecord(
                    id=node_id,
                    app_id=app_id,
                    name=app_name,
                    master=master_url,
                    status=state,
                    start_time=start_iso,
                    duration_ms=int(dur) if isinstance(dur, (int, float)) else None,
                )

    for raw_app in history_apps or []:
        app_id = str(raw_app.get("id") or "").strip()
        if not app_id:
            continue
        app_name = str(raw_app.get("name") or app_id)
        node_id = f"spark:app:{app_name}"
        attempts = raw_app.get("attempts") or [{}]
        latest = attempts[-1] if isinstance(attempts[-1], dict) else {}
        completed = bool(latest.get("completed", False))
        start_time = str(latest.get("startTime") or _epoch_ms_to_iso(latest.get("startTimeEpoch")))
        end_time = str(latest.get("endTime") or _epoch_ms_to_iso(latest.get("endTimeEpoch")))
        dur = latest.get("duration")
        apps_by_id[node_id] = SparkApplicationRecord(
            id=node_id,
            app_id=app_id,
            name=app_name,
            master=master_url,
            status="success" if completed else "running",
            start_time=start_time,
            end_time=end_time,
            duration_ms=int(dur) if isinstance(dur, (int, float)) else _duration_ms(start_time, end_time),
            spark_version=str(latest.get("appSparkVersion") or ""),
        )

        for raw_job in (history_jobs_by_app or {}).get(app_id, []):
            jid = str(raw_job.get("jobId") if raw_job.get("jobId") is not None else "")
            if not jid:
                continue
            j_start = str(raw_job.get("submissionTime") or "")
            j_end = str(raw_job.get("completionTime") or "")
            bundle.jobs.append(
                SparkJobNode(
                    id=f"spark:job:{app_id}:{jid}",
                    application_id=node_id,
                    job_id=jid,
                    name=str(raw_job.get("name") or f"job_{jid}"),
                    status=_SPARK_STATUS.get(str(raw_job.get("status") or "").upper(), "unknown"),
                    start_time=j_start,
                    end_time=j_end,
                    duration_ms=_duration_ms(j_start, j_end),
                    description=str(raw_job.get("description") or ""),
                )
            )

    bundle.applications = list(apps_by_id.values())
    return bundle


def _spark_app_and_job_name(ev: NormalizedEvent) -> tuple[str, str]:
    """Derive Spark application name and job name from an OpenLineage Spark job."""
    spark_props = (ev.job.facets or {}).get("spark_properties") or {}
    app_name = str(spark_props.get("spark.app.name") or "").strip()
    job_name = ev.job.name
    if not app_name:
        app_name = job_name.split(".", 1)[0] if "." in job_name else job_name
    return app_name, job_name


def _parent_airflow_task_id(ev: NormalizedEvent) -> str:
    """Resolve `airflow:task:<dag_id>.<task_id>` if OpenLineage `parent` facet points to Airflow."""
    p_name = ev.job.parent_job_name
    p_ns = ev.job.parent_job_namespace.lower()
    if p_name and ("airflow" in p_ns or "." in p_name):
        return f"airflow:task:{p_name}" if "." in p_name else ""
    return ""


def merge_spark_openlineage(
    bundle: SparkMetadataBundle,
    events: list[NormalizedEvent],
) -> SparkMetadataBundle:
    """Merge Spark OpenLineage RunEvents into a `SparkMetadataBundle`."""
    apps_by_id = {a.id: a for a in bundle.applications}
    apps_by_name = {a.name: a for a in bundle.applications}
    jobs_by_id = {j.id: j for j in bundle.jobs}
    job_latest_ts: dict[str, str] = {j.id: (j.end_time or j.start_time or "") for j in bundle.jobs}
    app_latest_ts: dict[str, str] = {a.id: (a.end_time or a.start_time or "") for a in bundle.applications}
    edge_keys = {(e.job_node_id, e.role, e.dataset.canonical_id) for e in bundle.dataset_edges}

    for ev in sorted(events, key=lambda e: e.run.event_time or ""):
        if ev.platform != "spark":
            continue

        app_name, job_name = _spark_app_and_job_name(ev)
        ol_app_id = ev.job.parent_run_id or ev.run.run_id
        spark_props = (ev.job.facets or {}).get("spark_properties") or {}
        master = str(spark_props.get("spark.master") or "")
        parent_task = _parent_airflow_task_id(ev)

        # Reuse matching REST app by name if present, else create deterministic app node by app_name
        app_node = apps_by_name.get(app_name)
        if app_node is None:
            app_node_id = f"spark:app:{app_name}"
            app_node = apps_by_id.get(app_node_id)
            if app_node is None:
                app_node = SparkApplicationRecord(
                    id=app_node_id,
                    app_id=ol_app_id,
                    name=app_name,
                    master=master,
                    status=ev.run.status,
                    start_time=ev.run.event_time if ev.run.event_type == "START" else "",
                    end_time=ev.run.event_time if ev.run.event_type in {"COMPLETE", "FAIL", "ABORT"} else "",
                    namespace=ev.job.namespace,
                    parent_airflow_task_id=parent_task,
                    parent_airflow_run_id=ev.run.parent_run_id,
                )
                apps_by_id[app_node_id] = app_node
                apps_by_name[app_name] = app_node
                app_latest_ts[app_node.id] = ev.run.event_time or ""
                bundle.applications.append(app_node)

        # Update app status/timestamps safely: newer runs supersede older runs; same run uses STATUS_PRIORITY
        prev_app_ts = app_latest_ts.get(app_node.id, "")
        if ev.run.event_time >= prev_app_ts:
            app_node.status = ev.run.status
            app_latest_ts[app_node.id] = ev.run.event_time
        elif STATUS_PRIORITY.get(ev.run.status, 0) >= STATUS_PRIORITY.get(app_node.status, 0):
            app_node.status = ev.run.status
        if ev.run.event_type == "START" and (not app_node.start_time or ev.run.event_time > app_node.start_time):
            app_node.start_time = ev.run.event_time
        if ev.run.event_type in {"COMPLETE", "FAIL", "ABORT"} and ev.run.event_time >= (app_node.end_time or ""):
            app_node.end_time = ev.run.event_time
        if parent_task and not app_node.parent_airflow_task_id:
            app_node.parent_airflow_task_id = parent_task
        app_node.duration_ms = _duration_ms(app_node.start_time, app_node.end_time) or app_node.duration_ms

        job_node_id = f"spark:job:{app_node.name}:{job_name}"
        job_node = jobs_by_id.get(job_node_id)
        if job_node is None:
            job_node = SparkJobNode(
                id=job_node_id,
                application_id=app_node.id,
                job_id=ev.run.run_id,
                name=job_name,
                status=ev.run.status,
                start_time=ev.run.event_time if ev.run.event_type == "START" else "",
                end_time=ev.run.event_time if ev.run.event_type in {"COMPLETE", "FAIL", "ABORT"} else "",
                description=ev.job.description,
                sql=ev.job.sql,
                error_message=ev.run.error_message,
                parent_airflow_task_id=parent_task,
            )
            jobs_by_id[job_node_id] = job_node
            job_latest_ts[job_node_id] = ev.run.event_time or ""
            bundle.jobs.append(job_node)
        else:
            same_run = job_node.job_id == ev.run.run_id
            prev_ts = job_latest_ts.get(job_node_id, "")
            if same_run:
                if STATUS_PRIORITY.get(ev.run.status, 0) >= STATUS_PRIORITY.get(job_node.status, 0):
                    job_node.status = ev.run.status
                if ev.run.error_message:
                    job_node.error_message = ev.run.error_message
            elif (ev.run.event_time or "") >= prev_ts:
                job_node.job_id = ev.run.run_id
                job_node.status = ev.run.status
                job_node.error_message = ev.run.error_message
                job_latest_ts[job_node_id] = ev.run.event_time or ""
                if ev.run.event_type == "START":
                    job_node.start_time = ev.run.event_time
                    job_node.end_time = ""
            if ev.run.event_type == "START" and (same_run and (not job_node.start_time or ev.run.event_time < job_node.start_time)):
                job_node.start_time = ev.run.event_time
            if ev.run.event_type in {"COMPLETE", "FAIL", "ABORT"} and (ev.run.event_time or "") >= (job_node.end_time or ""):
                job_node.end_time = ev.run.event_time
            if ev.job.sql and not job_node.sql:
                job_node.sql = ev.job.sql
            if parent_task and not job_node.parent_airflow_task_id:
                job_node.parent_airflow_task_id = parent_task
            job_node.duration_ms = _duration_ms(job_node.start_time, job_node.end_time) or job_node.duration_ms

        for ds in ev.inputs + ev.outputs:
            key = (job_node_id, ds.role, ds.identity.canonical_id)
            if key not in edge_keys:
                edge_keys.add(key)
                bundle.dataset_edges.append(
                    SparkDatasetEdge(
                        job_node_id=job_node_id,
                        application_id=app_node.id,
                        role=ds.role,
                        dataset=ds.identity,
                        schema_fields=ds.schema_fields,
                        description=ds.description,
                        operation="read" if ds.role == "input" else "write",
                        evidence="openlineage",
                    )
                )

        bundle.warnings.extend(ev.warnings)

    return bundle
