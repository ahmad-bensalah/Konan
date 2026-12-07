"""Normalize OpenLineage events from Apache Airflow and Apache Spark."""

from __future__ import annotations

import hashlib
import json
from typing import Any

from ingestion.dataset_identity import normalize_dataset_identity
from integrations.openlineage.models import (
    NormalizedDataset,
    NormalizedEvent,
    NormalizedJob,
    NormalizedRun,
    OpenLineageDataset,
    OpenLineageRunEvent,
)

_EVENT_STATUS = {
    "START": "running",
    "RUNNING": "running",
    "COMPLETE": "success",
    "FAIL": "failed",
    "ABORT": "aborted",
}

# Status precedence for out-of-order OpenLineage events: terminal states win over START/RUNNING.
STATUS_PRIORITY = {
    "unknown": 0,
    "running": 1,
    "aborted": 2,
    "success": 3,
    "failed": 4,
}


def detect_platform(event: OpenLineageRunEvent) -> str:
    """Detect whether an OpenLineage event originated from Airflow, Spark, or another producer."""
    job_facets = event.job.facets or {}
    run_facets = event.run.facets or {}
    proc = (run_facets.get("processing_engine") or {}).get("name", "")
    job_type = (job_facets.get("jobType") or {}).get("processingType", "")
    integration = (job_facets.get("jobType") or {}).get("integration", "")
    producer = (event.producer or "").lower()
    ns = (event.job.namespace or "").lower()

    hint = " ".join(
        str(x).lower() for x in (proc, job_type, integration, producer, ns) if x
    )
    if "spark" in hint or "spark_logicalPlan" in run_facets or "spark.logicalPlan" in run_facets:
        return "spark"
    if "airflow" in hint or "airflow" in run_facets or "airflow_version" in run_facets:
        return "airflow"
    return "openlineage"


def _extract_schema_fields(ds: OpenLineageDataset) -> list[dict[str, str]]:
    schema_facet = (ds.facets or {}).get("schema") or {}
    fields = schema_facet.get("fields") or []
    out: list[dict[str, str]] = []
    for f in fields:
        if not isinstance(f, dict) or not f.get("name"):
            continue
        out.append(
            {
                "name": str(f["name"]).lower(),
                "type": str(f.get("type") or ""),
                "description": str(f.get("description") or ""),
            }
        )
    return out


def _normalize_dataset(ds: OpenLineageDataset, role: str) -> NormalizedDataset:
    facets = ds.facets or {}
    ds_source = facets.get("dataSource") or {}
    symlinks = (facets.get("symlinks") or {}).get("identifiers") or []

    uri = str(ds_source.get("uri") or "")
    ns = ds.namespace
    name = ds.name
    # If symlinks provide a catalog/table identifier, prefer explicit schema.table hints while preserving namespace
    db = ""
    sch = ""
    platform = None
    if symlinks and isinstance(symlinks, list):
        first = symlinks[0] if isinstance(symlinks[0], dict) else {}
        if first.get("type") == "TABLE" and first.get("name"):
            name = str(first["name"])
            ns = str(first.get("namespace") or ns)

    identity = normalize_dataset_identity(
        ns,
        name,
        platform=platform,
        database=db,
        schema=sch,
        uri=uri or (ns if "://" in ns else ""),
    )
    doc_facet = facets.get("documentation") or {}
    return NormalizedDataset(
        identity=identity,
        raw_namespace=ds.namespace,
        raw_name=ds.name,
        role=role,
        schema_fields=_extract_schema_fields(ds),
        description=str(doc_facet.get("description") or ""),
        facets=facets,
    )


def _split_airflow_job_name(job_name: str) -> tuple[str, str]:
    """Airflow OpenLineage jobs are named `<dag_id>` or `<dag_id>.<task_id>`."""
    if "." in job_name:
        dag_id, task_id = job_name.split(".", 1)
        return dag_id, task_id
    return job_name, ""


def _event_dedup_key(event: OpenLineageRunEvent) -> str:
    payload = {
        "eventType": event.eventType.upper(),
        "eventTime": event.eventTime,
        "runId": event.run.runId,
        "job": {"namespace": event.job.namespace, "name": event.job.name},
        "inputs": [(i.namespace, i.name) for i in event.inputs],
        "outputs": [(o.namespace, o.name) for o in event.outputs],
    }
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode("utf-8")).hexdigest()[:24]


def normalize_event(raw: dict[str, Any] | OpenLineageRunEvent) -> NormalizedEvent:
    """Normalize a single OpenLineage RunEvent into platform-neutral Konan entities."""
    event = raw if isinstance(raw, OpenLineageRunEvent) else OpenLineageRunEvent.model_validate(raw)
    warnings: list[str] = []
    platform = detect_platform(event)

    event_type = (event.eventType or "OTHER").upper()
    status = _EVENT_STATUS.get(event_type, "unknown")

    job_facets = event.job.facets or {}
    run_facets = event.run.facets or {}
    job_type_facet = job_facets.get("jobType") or {}
    job_type = str(job_type_facet.get("jobType") or "").upper()

    dag_id, task_id = ("", "")
    if platform == "airflow":
        dag_id, task_id = _split_airflow_job_name(event.job.name)
        if not job_type:
            job_type = "TASK" if task_id else "DAG"
    elif platform == "spark" and not job_type:
        job_type = "SPARK_JOB"

    parent_facet = run_facets.get("parent") or {}
    parent_job = parent_facet.get("job") or {}
    parent_run = parent_facet.get("run") or {}

    doc_facet = job_facets.get("documentation") or {}
    sql_facet = job_facets.get("sql") or {}
    err_facet = run_facets.get("errorMessage") or {}
    nom_facet = run_facets.get("nominalTime") or {}

    if not event.eventTime:
        warnings.append("missing_event_time")

    job_id = f"{platform}:{event.job.namespace}:{event.job.name}"
    norm_job = NormalizedJob(
        id=job_id,
        platform=platform,
        namespace=event.job.namespace,
        name=event.job.name,
        job_type=job_type,
        dag_id=dag_id,
        task_id=task_id,
        description=str(doc_facet.get("description") or ""),
        sql=str(sql_facet.get("query") or ""),
        parent_job_namespace=str(parent_job.get("namespace") or ""),
        parent_job_name=str(parent_job.get("name") or ""),
        parent_run_id=str(parent_run.get("runId") or ""),
        facets=job_facets,
    )

    norm_run = NormalizedRun(
        id=f"{platform}:run:{event.run.runId}",
        run_id=event.run.runId,
        job_id=job_id,
        platform=platform,
        event_type=event_type,
        status=status,
        event_time=event.eventTime or "",
        error_message=str(err_facet.get("message") or ""),
        nominal_start_time=str(nom_facet.get("nominalStartTime") or ""),
        nominal_end_time=str(nom_facet.get("nominalEndTime") or ""),
        parent_run_id=str(parent_run.get("runId") or ""),
        parent_job_name=str(parent_job.get("name") or ""),
        parent_job_namespace=str(parent_job.get("namespace") or ""),
    )

    inputs = [_normalize_dataset(ds, "input") for ds in event.inputs]
    outputs = [_normalize_dataset(ds, "output") for ds in event.outputs]

    return NormalizedEvent(
        dedup_key=_event_dedup_key(event),
        platform=platform,
        job=norm_job,
        run=norm_run,
        inputs=inputs,
        outputs=outputs,
        warnings=warnings,
    )


def parse_openlineage_payload(payload: dict[str, Any] | list[dict[str, Any]]) -> list[NormalizedEvent]:
    """Parse either a single OpenLineage event dict or a list/batch of events."""
    items = payload if isinstance(payload, list) else [payload]
    return [normalize_event(item) for item in items]
