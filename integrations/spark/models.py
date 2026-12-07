"""Typed models for Apache Spark applications, jobs, and dataset lineage."""

from __future__ import annotations

from dataclasses import dataclass, field

from ingestion.dataset_identity import DatasetIdentity


@dataclass
class SparkApplicationRecord:
    id: str  # e.g. "spark:app:<app_id_or_name>"
    app_id: str
    name: str
    master: str = ""
    status: str = "unknown"  # running | success | failed | unknown
    start_time: str = ""
    end_time: str = ""
    duration_ms: int | None = None
    spark_version: str = ""
    namespace: str = ""
    parent_airflow_task_id: str = ""
    parent_airflow_run_id: str = ""


@dataclass
class SparkJobNode:
    id: str  # e.g. "spark:job:<app_id>:<job_name_or_id>"
    application_id: str
    job_id: str
    name: str
    status: str = "unknown"
    start_time: str = ""
    end_time: str = ""
    duration_ms: int | None = None
    description: str = ""
    sql: str = ""
    error_message: str = ""
    parent_airflow_task_id: str = ""


@dataclass
class SparkDatasetEdge:
    job_node_id: str
    application_id: str
    role: str  # "input" | "output"
    dataset: DatasetIdentity
    schema_fields: list[dict[str, str]] = field(default_factory=list)
    description: str = ""
    operation: str = ""  # read | write
    evidence: str = "openlineage"


@dataclass
class SparkMetadataBundle:
    applications: list[SparkApplicationRecord] = field(default_factory=list)
    jobs: list[SparkJobNode] = field(default_factory=list)
    dataset_edges: list[SparkDatasetEdge] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)


@dataclass
class SparkSyncResult:
    connected: bool
    endpoint: str
    applications_count: int = 0
    jobs_count: int = 0
    dataset_edges_count: int = 0
    openlineage_events_count: int = 0
    error: str | None = None
    warnings: list[str] = field(default_factory=list)
