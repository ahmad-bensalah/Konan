"""Typed models for raw OpenLineage events and normalized cross-platform lineage."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from ingestion.dataset_identity import DatasetIdentity


class OpenLineageRun(BaseModel):
    model_config = ConfigDict(extra="allow")

    runId: str = Field(min_length=1)
    facets: dict[str, Any] = Field(default_factory=dict)


class OpenLineageJob(BaseModel):
    model_config = ConfigDict(extra="allow")

    namespace: str = Field(min_length=1)
    name: str = Field(min_length=1)
    facets: dict[str, Any] = Field(default_factory=dict)


class OpenLineageDataset(BaseModel):
    model_config = ConfigDict(extra="allow")

    namespace: str = Field(default="default")
    name: str = Field(min_length=1)
    facets: dict[str, Any] = Field(default_factory=dict)
    inputFacets: dict[str, Any] = Field(default_factory=dict)
    outputFacets: dict[str, Any] = Field(default_factory=dict)


class OpenLineageRunEvent(BaseModel):
    """OpenLineage RunEvent (v1/v2 compatible) tolerating incomplete facets."""

    model_config = ConfigDict(extra="allow")

    eventType: str = Field(default="OTHER")
    eventTime: str = Field(default="")
    run: OpenLineageRun
    job: OpenLineageJob
    inputs: list[OpenLineageDataset] = Field(default_factory=list)
    outputs: list[OpenLineageDataset] = Field(default_factory=list)
    producer: str = ""
    schemaURL: str = ""


@dataclass(frozen=True)
class NormalizedDataset:
    identity: DatasetIdentity
    raw_namespace: str
    raw_name: str
    role: str  # "input" | "output"
    schema_fields: list[dict[str, str]] = field(default_factory=list)
    description: str = ""
    facets: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class NormalizedJob:
    id: str
    platform: str  # "airflow" | "spark" | "openlineage"
    namespace: str
    name: str
    job_type: str = ""  # e.g. "DAG", "TASK", "SPARK_APPLICATION", "SPARK_JOB"
    dag_id: str = ""
    task_id: str = ""
    description: str = ""
    sql: str = ""
    parent_job_namespace: str = ""
    parent_job_name: str = ""
    parent_run_id: str = ""
    facets: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class NormalizedRun:
    id: str
    run_id: str
    job_id: str
    platform: str
    event_type: str  # START | RUNNING | COMPLETE | FAIL | ABORT | OTHER
    status: str  # running | success | failed | aborted | unknown
    event_time: str
    error_message: str = ""
    nominal_start_time: str = ""
    nominal_end_time: str = ""
    parent_run_id: str = ""
    parent_job_name: str = ""
    parent_job_namespace: str = ""


@dataclass(frozen=True)
class NormalizedEvent:
    dedup_key: str
    platform: str
    job: NormalizedJob
    run: NormalizedRun
    inputs: list[NormalizedDataset] = field(default_factory=list)
    outputs: list[NormalizedDataset] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
