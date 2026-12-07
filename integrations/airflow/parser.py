"""Parse Airflow REST payloads and Airflow OpenLineage events into unified models.

Important invariant:
Airflow task control-flow dependencies (`downstream_task_ids`) represent execution order
(`DEPENDS_ON_TASK`), NEVER dataset lineage. Dataset `READS`/`WRITES` edges are created
only when evidenced by OpenLineage events or explicit dataset inlet/outlet metadata.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from ingestion.dataset_identity import normalize_dataset_identity
from integrations.airflow.models import (
    AirflowDag,
    AirflowDagRun,
    AirflowDatasetEdge,
    AirflowMetadataBundle,
    AirflowTask,
    AirflowTaskDependency,
    AirflowTaskInstance,
)
from integrations.openlineage.models import NormalizedEvent
from integrations.openlineage.normalizer import STATUS_PRIORITY

_AIRFLOW_STATUS_MAP = {
    "success": "success",
    "failed": "failed",
    "running": "running",
    "queued": "queued",
    "up_for_retry": "running",
    "upstream_failed": "failed",
    "skipped": "skipped",
}


def _parse_ts(ts: str | None) -> datetime | None:
    if not ts:
        return None
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        return None


def _duration_ms(start: str | None, end: str | None) -> int | None:
    dt_start = _parse_ts(start)
    dt_end = _parse_ts(end)
    if dt_start and dt_end:
        diff = int((dt_end - dt_start).total_seconds() * 1000)
        return max(0, diff)
    return None


def _schedule_str(dag: dict[str, Any]) -> str:
    si = dag.get("schedule_interval")
    if isinstance(si, dict):
        return str(si.get("value") or si.get("__type") or "")
    if si is None:
        return str(dag.get("timetable_description") or "")
    return str(si)


def _normalize_status(raw: str | None) -> str:
    return _AIRFLOW_STATUS_MAP.get((raw or "").lower(), (raw or "unknown").lower())


def parse_airflow_rest_bundle(
    dags_payload: list[dict[str, Any]],
    tasks_by_dag: dict[str, list[dict[str, Any]]],
    runs_by_dag: dict[str, list[dict[str, Any]]],
    task_instances_by_dag_run: dict[tuple[str, str], list[dict[str, Any]]] | None = None,
) -> AirflowMetadataBundle:
    """Parse Airflow REST API payloads into an `AirflowMetadataBundle`."""
    bundle = AirflowMetadataBundle()
    seen_task_ids: set[str] = set()
    seen_deps: set[tuple[str, str]] = set()
    seen_edges: set[tuple[str, str, str]] = set()

    for raw_dag in dags_payload:
        dag_id = str(raw_dag.get("dag_id") or "").strip()
        if not dag_id:
            continue
        pipeline_id = f"airflow:dag:{dag_id}"
        tags = [
            str(t.get("name") if isinstance(t, dict) else t)
            for t in (raw_dag.get("tags") or [])
            if t
        ]
        bundle.dags.append(
            AirflowDag(
                id=pipeline_id,
                dag_id=dag_id,
                name=dag_id,
                description=str(raw_dag.get("description") or ""),
                schedule=_schedule_str(raw_dag),
                is_paused=bool(raw_dag.get("is_paused", False)),
                is_active=bool(raw_dag.get("is_active", True)),
                owners=[str(o) for o in (raw_dag.get("owners") or []) if o],
                tags=tags,
                fileloc=str(raw_dag.get("fileloc") or ""),
            )
        )

        for raw_task in tasks_by_dag.get(dag_id, []):
            task_id = str(raw_task.get("task_id") or "").strip()
            if not task_id:
                continue
            task_node_id = f"airflow:task:{dag_id}.{task_id}"
            seen_task_ids.add(task_node_id)
            operator = str(
                raw_task.get("class_ref", {}).get("class_name")
                if isinstance(raw_task.get("class_ref"), dict)
                else raw_task.get("operator_name") or raw_task.get("task_type") or ""
            )
            bundle.tasks.append(
                AirflowTask(
                    id=task_node_id,
                    dag_id=dag_id,
                    pipeline_id=pipeline_id,
                    task_id=task_id,
                    name=f"{dag_id}.{task_id}",
                    operator=operator,
                    description=str(raw_task.get("doc_md") or raw_task.get("doc") or ""),
                    trigger_rule=str(raw_task.get("trigger_rule") or ""),
                    retries=int(raw_task.get("retries") or 0),
                    doc_md=str(raw_task.get("doc_md") or ""),
                )
            )

            # Control-flow task dependencies only (never treated as data lineage)
            for down in raw_task.get("downstream_task_ids") or []:
                down_id = f"airflow:task:{dag_id}.{down}"
                pair = (task_node_id, down_id)
                if pair not in seen_deps:
                    seen_deps.add(pair)
                    bundle.dependencies.append(AirflowTaskDependency(task_node_id, down_id))

            # Explicit Airflow inlets / outlets dataset declarations if present
            for role, key in (("input", "inlets"), ("output", "outlets")):
                for ds_ref in raw_task.get(key) or []:
                    uri = ds_ref.get("uri") if isinstance(ds_ref, dict) else str(ds_ref)
                    if not uri:
                        continue
                    ident = normalize_dataset_identity(
                        (ds_ref.get("namespace") if isinstance(ds_ref, dict) else None) or "airflow",
                        str(uri),
                        uri=str(uri),
                    )
                    edge_key = (task_node_id, role, ident.canonical_id)
                    if edge_key not in seen_edges:
                        seen_edges.add(edge_key)
                        bundle.dataset_edges.append(
                            AirflowDatasetEdge(
                                task_node_id=task_node_id,
                                dag_id=dag_id,
                                task_id=task_id,
                                role=role,
                                dataset=ident,
                                evidence="explicit_declaration",
                            )
                        )

        for raw_run in runs_by_dag.get(dag_id, []):
            run_id = str(raw_run.get("dag_run_id") or raw_run.get("run_id") or "").strip()
            if not run_id:
                continue
            start_time = str(raw_run.get("start_date") or "")
            end_time = str(raw_run.get("end_date") or "")
            pipe_run_id = f"airflow:run:{dag_id}:{run_id}"
            bundle.runs.append(
                AirflowDagRun(
                    id=pipe_run_id,
                    dag_id=dag_id,
                    pipeline_id=pipeline_id,
                    run_id=run_id,
                    status=_normalize_status(raw_run.get("state")),
                    execution_date=str(raw_run.get("logical_date") or raw_run.get("execution_date") or ""),
                    start_time=start_time,
                    end_time=end_time,
                    duration_ms=_duration_ms(start_time, end_time),
                    external_trigger=bool(raw_run.get("external_trigger", False)),
                    error_message=str(raw_run.get("note") or ""),
                    source="airflow_api",
                )
            )

            for ti in (task_instances_by_dag_run or {}).get((dag_id, run_id), []):
                t_id = str(ti.get("task_id") or "").strip()
                if not t_id:
                    continue
                ti_start = str(ti.get("start_date") or "")
                ti_end = str(ti.get("end_date") or "")
                dur = ti.get("duration")
                dur_ms = int(float(dur) * 1000) if dur is not None else _duration_ms(ti_start, ti_end)
                bundle.task_instances.append(
                    AirflowTaskInstance(
                        id=f"airflow:ti:{dag_id}:{run_id}:{t_id}",
                        dag_id=dag_id,
                        task_node_id=f"airflow:task:{dag_id}.{t_id}",
                        task_id=t_id,
                        run_id=run_id,
                        pipeline_run_id=pipe_run_id,
                        status=_normalize_status(ti.get("state")),
                        start_time=ti_start,
                        end_time=ti_end,
                        duration_ms=dur_ms,
                        try_number=int(ti.get("try_number") or 1),
                        operator=str(ti.get("operator") or ""),
                    )
                )

    # Filter dependencies where downstream task was not listed
    bundle.dependencies = [
        d for d in bundle.dependencies if d.upstream_task_id in seen_task_ids and d.downstream_task_id in seen_task_ids
    ]
    return bundle


def merge_airflow_openlineage(
    bundle: AirflowMetadataBundle,
    events: list[NormalizedEvent],
) -> AirflowMetadataBundle:
    """Enrich an `AirflowMetadataBundle` with normalized Airflow OpenLineage events.

    Handles duplicate and out-of-order events safely.
    """
    dag_by_id = {d.dag_id: d for d in bundle.dags}
    task_by_id = {t.id: t for t in bundle.tasks}
    run_by_id = {r.id: r for r in bundle.runs}
    edge_keys = {(e.task_node_id, e.role, e.dataset.canonical_id) for e in bundle.dataset_edges}

    for ev in events:
        if ev.platform != "airflow":
            continue
        dag_id = ev.job.dag_id or ev.job.name
        task_id = ev.job.task_id
        pipeline_id = f"airflow:dag:{dag_id}"

        if dag_id not in dag_by_id:
            dag = AirflowDag(
                id=pipeline_id,
                dag_id=dag_id,
                name=dag_id,
                description=ev.job.description if not task_id else "",
            )
            dag_by_id[dag_id] = dag
            bundle.dags.append(dag)

        task_node_id = ""
        if task_id:
            task_node_id = f"airflow:task:{dag_id}.{task_id}"
            if task_node_id not in task_by_id:
                task = AirflowTask(
                    id=task_node_id,
                    dag_id=dag_id,
                    pipeline_id=pipeline_id,
                    task_id=task_id,
                    name=f"{dag_id}.{task_id}",
                    description=ev.job.description,
                )
                task_by_id[task_node_id] = task
                bundle.tasks.append(task)
            elif ev.job.description and not task_by_id[task_node_id].description:
                task_by_id[task_node_id].description = ev.job.description

        # Merge run state with out-of-order status precedence
        run_key = f"airflow:run:{dag_id}:{ev.run.run_id}"
        existing_run = run_by_id.get(run_key)
        if existing_run is None:
            new_run = AirflowDagRun(
                id=run_key,
                dag_id=dag_id,
                pipeline_id=pipeline_id,
                run_id=ev.run.run_id,
                status=ev.run.status,
                execution_date=ev.run.nominal_start_time or ev.run.event_time,
                start_time=ev.run.event_time if ev.run.event_type == "START" else "",
                end_time=ev.run.event_time if ev.run.event_type in {"COMPLETE", "FAIL", "ABORT"} else "",
                error_message=ev.run.error_message,
                source="openlineage",
            )
            run_by_id[run_key] = new_run
            bundle.runs.append(new_run)
        else:
            cur_prio = STATUS_PRIORITY.get(existing_run.status, 0)
            new_prio = STATUS_PRIORITY.get(ev.run.status, 0)
            if new_prio >= cur_prio:
                existing_run.status = ev.run.status
            if ev.run.event_type == "START" and (not existing_run.start_time or ev.run.event_time < existing_run.start_time):
                existing_run.start_time = ev.run.event_time
            if ev.run.event_type in {"COMPLETE", "FAIL", "ABORT"} and ev.run.event_time:
                existing_run.end_time = ev.run.event_time
            if ev.run.error_message:
                existing_run.error_message = ev.run.error_message
            existing_run.duration_ms = _duration_ms(existing_run.start_time, existing_run.end_time) or existing_run.duration_ms

        # Only attach dataset edges when OpenLineage actually reported inputs/outputs on a task
        if task_node_id:
            for ds in ev.inputs + ev.outputs:
                key = (task_node_id, ds.role, ds.identity.canonical_id)
                if key not in edge_keys:
                    edge_keys.add(key)
                    bundle.dataset_edges.append(
                        AirflowDatasetEdge(
                            task_node_id=task_node_id,
                            dag_id=dag_id,
                            task_id=task_id,
                            role=ds.role,
                            dataset=ds.identity,
                            schema_fields=ds.schema_fields,
                            description=ds.description,
                            evidence="openlineage",
                        )
                    )

        bundle.warnings.extend(ev.warnings)

    return bundle
