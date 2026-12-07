"""Typed models for Apache Airflow metadata and execution state."""

from __future__ import annotations

from dataclasses import dataclass, field

from ingestion.dataset_identity import DatasetIdentity


@dataclass
class AirflowDag:
    id: str  # e.g. "airflow:dag:<dag_id>"
    dag_id: str
    name: str
    description: str = ""
    schedule: str = ""
    is_paused: bool = False
    is_active: bool = True
    owners: list[str] = field(default_factory=list)
    tags: list[str] = field(default_factory=list)
    fileloc: str = ""


@dataclass
class AirflowTask:
    id: str  # e.g. "airflow:task:<dag_id>.<task_id>"
    dag_id: str
    pipeline_id: str
    task_id: str
    name: str
    operator: str = ""
    description: str = ""
    trigger_rule: str = ""
    retries: int = 0
    doc_md: str = ""


@dataclass
class AirflowTaskDependency:
    upstream_task_id: str
    downstream_task_id: str


@dataclass
class AirflowDagRun:
    id: str  # e.g. "airflow:run:<dag_id>:<run_id>"
    dag_id: str
    pipeline_id: str
    run_id: str
    status: str  # running | success | failed | queued | unknown
    execution_date: str = ""
    start_time: str = ""
    end_time: str = ""
    duration_ms: int | None = None
    external_trigger: bool = False
    error_message: str = ""
    source: str = "airflow_api"  # airflow_api | openlineage


@dataclass
class AirflowTaskInstance:
    id: str
    dag_id: str
    task_node_id: str
    task_id: str
    run_id: str
    pipeline_run_id: str
    status: str
    start_time: str = ""
    end_time: str = ""
    duration_ms: int | None = None
    try_number: int = 1
    operator: str = ""
    error_message: str = ""


@dataclass
class AirflowDatasetEdge:
    task_node_id: str
    dag_id: str
    task_id: str
    role: str  # "input" | "output"
    dataset: DatasetIdentity
    schema_fields: list[dict[str, str]] = field(default_factory=list)
    description: str = ""
    evidence: str = "openlineage"  # openlineage | explicit_declaration


@dataclass
class AirflowMetadataBundle:
    dags: list[AirflowDag] = field(default_factory=list)
    tasks: list[AirflowTask] = field(default_factory=list)
    dependencies: list[AirflowTaskDependency] = field(default_factory=list)
    runs: list[AirflowDagRun] = field(default_factory=list)
    task_instances: list[AirflowTaskInstance] = field(default_factory=list)
    dataset_edges: list[AirflowDatasetEdge] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)


@dataclass
class AirflowSyncResult:
    connected: bool
    endpoint: str
    dags_count: int = 0
    tasks_count: int = 0
    runs_count: int = 0
    dataset_edges_count: int = 0
    openlineage_events_count: int = 0
    error: str | None = None
    warnings: list[str] = field(default_factory=list)
