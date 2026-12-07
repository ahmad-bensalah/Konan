"""Unified Neo4j graph writer across Apache Airflow, Apache Spark, OpenLineage, and dbt.

All writes are idempotent (`MERGE` + `UNWIND` with unique constraints) and parameterized.
Reprocessing one integration preserves nodes and edges from the other integrations.
"""

from __future__ import annotations

import json
import time
from typing import TYPE_CHECKING, Any

from neo4j import Driver

from ingestion.dataset_identity import (
    DatasetIdentity,
    TableCandidate,
    match_dataset_to_table,
    normalize_dataset_identity,
)

if TYPE_CHECKING:
    from integrations.airflow.models import AirflowMetadataBundle
    from integrations.openlineage.models import NormalizedEvent
    from integrations.spark.models import SparkMetadataBundle

UNIFIED_CONSTRAINTS = [
    "CREATE CONSTRAINT platform_id IF NOT EXISTS FOR (n:Platform) REQUIRE n.id IS UNIQUE",
    "CREATE CONSTRAINT pipeline_id IF NOT EXISTS FOR (n:Pipeline) REQUIRE n.id IS UNIQUE",
    "CREATE CONSTRAINT task_id IF NOT EXISTS FOR (n:Task) REQUIRE n.id IS UNIQUE",
    "CREATE CONSTRAINT pipeline_run_id IF NOT EXISTS FOR (n:PipelineRun) REQUIRE n.id IS UNIQUE",
    "CREATE CONSTRAINT spark_app_id IF NOT EXISTS FOR (n:SparkApplication) REQUIRE n.id IS UNIQUE",
    "CREATE CONSTRAINT spark_job_id IF NOT EXISTS FOR (n:SparkJob) REQUIRE n.id IS UNIQUE",
    "CREATE CONSTRAINT dataset_id IF NOT EXISTS FOR (n:Dataset) REQUIRE n.id IS UNIQUE",
    "CREATE INDEX dataset_canonical IF NOT EXISTS FOR (n:Dataset) ON (n.canonical_id)",
    "CREATE INDEX table_canonical IF NOT EXISTS FOR (n:Table) ON (n.canonical_id)",
]


def ensure_unified_schema(driver: Driver) -> None:
    for query in UNIFIED_CONSTRAINTS:
        driver.execute_query(query)


def ensure_platform(driver: Driver, platform_id: str, name: str, kind: str) -> None:
    driver.execute_query(
        """
        MERGE (p:Platform {id: $id})
        SET p.name = $name, p.kind = $kind, p.updated_at = $now
        """,
        id=platform_id,
        name=name,
        kind=kind,
        now=time.strftime("%Y-%m-%d %H:%M:%S"),
    )


def load_table_candidates(driver: Driver) -> list[TableCandidate]:
    records = driver.execute_query(
        """
        MATCH (t:Table)
        RETURN t.id AS id, t.name AS name, coalesce(t.relation, t.name) AS relation,
               coalesce(t.database, '') AS database, coalesce(t.schema, '') AS schema,
               coalesce(t.platform, '') AS platform, coalesce(t.canonical_id, '') AS canonical_id,
               coalesce(t.namespace, '') AS namespace
        """
    ).records
    return [
        TableCandidate(
            id=r["id"],
            name=r["name"],
            relation=r["relation"],
            database=r["database"],
            schema=r["schema"],
            platform=r["platform"],
            canonical_id=r["canonical_id"],
            namespace=r["namespace"],
        )
        for r in records
    ]


def _link_dataset_edges(
    driver: Driver,
    edges: list[dict[str, Any]],
    *,
    job_label: str,
    owner_label: str,
) -> None:
    """Resolve datasets safely against existing `:Table` nodes or merge `:Dataset` nodes."""
    if not edges:
        return
    candidates = load_table_candidates(driver)

    unresolved_datasets: dict[str, dict[str, Any]] = {}
    table_reads: list[dict[str, Any]] = []
    table_writes: list[dict[str, Any]] = []
    ds_reads: list[dict[str, Any]] = []
    ds_writes: list[dict[str, Any]] = []
    owner_table_consumes: list[dict[str, Any]] = []
    owner_table_produces: list[dict[str, Any]] = []
    owner_ds_consumes: list[dict[str, Any]] = []
    owner_ds_produces: list[dict[str, Any]] = []

    now = time.strftime("%Y-%m-%d %H:%M:%S")
    for e in edges:
        ident: DatasetIdentity = e["dataset"]
        matched, reason = match_dataset_to_table(ident, candidates)
        row_base = {
            "job_id": e["job_node_id"],
            "owner_id": e["owner_node_id"],
            "evidence": e.get("evidence", "openlineage"),
            "match_reason": reason,
        }
        if matched is not None:
            row = {**row_base, "target_id": matched.id}
            if e["role"] == "input":
                table_reads.append(row)
                owner_table_consumes.append(row)
            else:
                table_writes.append(row)
                owner_table_produces.append(row)
        else:
            ds_id = ident.canonical_id
            if ds_id not in unresolved_datasets:
                unresolved_datasets[ds_id] = {
                    "id": ds_id,
                    "canonical_id": ident.canonical_id,
                    "name": ident.qualified_name or ident.name,
                    "short_name": ident.name,
                    "namespace": ident.namespace,
                    "database": ident.database,
                    "schema": ident.schema,
                    "platform": ident.platform,
                    "uri": ident.uri,
                    "description": e.get("description", ""),
                    "schema_fields": json.dumps(e.get("schema_fields") or []),
                    "match_status": "unresolved",
                    "last_updated_at": now,
                }
            row = {**row_base, "target_id": ds_id}
            if e["role"] == "input":
                ds_reads.append(row)
                owner_ds_consumes.append(row)
            else:
                ds_writes.append(row)
                owner_ds_produces.append(row)

    if unresolved_datasets:
        driver.execute_query(
            """
            UNWIND $rows AS row
            MERGE (d:Dataset {id: row.id})
            SET d.canonical_id = row.canonical_id,
                d.name = row.name,
                d.short_name = row.short_name,
                d.namespace = row.namespace,
                d.database = row.database,
                d.schema = row.schema,
                d.platform = row.platform,
                d.uri = row.uri,
                d.description = CASE WHEN row.description <> '' THEN row.description ELSE coalesce(d.description, '') END,
                d.schema_fields = CASE WHEN row.schema_fields <> '[]' THEN row.schema_fields ELSE coalesce(d.schema_fields, '[]') END,
                d.match_status = row.match_status,
                d.last_updated_at = row.last_updated_at
            """,
            rows=list(unresolved_datasets.values()),
        )

    for rel, target_label, rows in (
        ("READS", "Table", table_reads),
        ("WRITES", "Table", table_writes),
        ("READS", "Dataset", ds_reads),
        ("WRITES", "Dataset", ds_writes),
    ):
        if rows:
            driver.execute_query(
                f"""
                UNWIND $rows AS row
                MATCH (j:{job_label} {{id: row.job_id}})
                MATCH (t:{target_label} {{id: row.target_id}})
                MERGE (j)-[r:{rel}]->(t)
                SET r.evidence = row.evidence, r.match_reason = row.match_reason
                """,
                rows=rows,
            )

    for rel, target_label, rows in (
        ("CONSUMES", "Table", owner_table_consumes),
        ("PRODUCES", "Table", owner_table_produces),
        ("CONSUMES", "Dataset", owner_ds_consumes),
        ("PRODUCES", "Dataset", owner_ds_produces),
    ):
        if rows:
            driver.execute_query(
                f"""
                UNWIND $rows AS row
                MATCH (o:{owner_label} {{id: row.owner_id}})
                MATCH (t:{target_label} {{id: row.target_id}})
                MERGE (o)-[r:{rel}]->(t)
                SET r.evidence = row.evidence, r.match_reason = row.match_reason
                """,
                rows=rows,
            )


def reconcile_datasets_with_tables(driver: Driver) -> int:
    """Connect or promote existing `:Dataset` nodes that now match newly imported `:Table` nodes."""
    candidates = load_table_candidates(driver)
    if not candidates:
        return 0
    datasets = driver.execute_query(
        """
        MATCH (d:Dataset)
        RETURN d.id AS id, d.canonical_id AS canonical_id, d.name AS name,
               coalesce(d.namespace, '') AS namespace, coalesce(d.database, '') AS database,
               coalesce(d.schema, '') AS schema, coalesce(d.platform, '') AS platform,
               coalesce(d.uri, '') AS uri
        """
    ).records
    reconciled = 0
    for d in datasets:
        ident = normalize_dataset_identity(
            d["namespace"],
            d["name"],
            platform=d["platform"],
            database=d["database"],
            schema=d["schema"],
            uri=d["uri"],
        )
        matched, reason = match_dataset_to_table(ident, candidates)
        if matched is None:
            continue
        for rel in ("READS", "WRITES", "CONSUMES", "PRODUCES"):
            driver.execute_query(
                f"""
                MATCH (src)-[r:{rel}]->(d:Dataset {{id: $ds_id}})
                MATCH (t:Table {{id: $table_id}})
                MERGE (src)-[nr:{rel}]->(t)
                SET nr.evidence = coalesce(r.evidence, 'reconciled'), nr.match_reason = $reason
                DELETE r
                """,
                ds_id=d["id"],
                table_id=matched.id,
                reason=reason,
            )
        driver.execute_query(
            """
            MATCH (d:Dataset {id: $ds_id})
            WHERE NOT (d)--()
            DELETE d
            """,
            ds_id=d["id"],
        )
        reconciled += 1
    return reconciled


def write_airflow_bundle(driver: Driver, bundle: AirflowMetadataBundle) -> dict[str, int]:
    """Idempotently persist Airflow DAGs, tasks, dependencies, runs, and dataset edges."""
    ensure_unified_schema(driver)
    ensure_platform(driver, "platform:airflow", "Apache Airflow", "orchestration")

    if bundle.dags:
        driver.execute_query(
            """
            UNWIND $rows AS row
            MERGE (p:Pipeline {id: row.id})
            SET p.dag_id = row.dag_id,
                p.name = row.name,
                p.platform = 'airflow',
                p.description = row.description,
                p.schedule = row.schedule,
                p.is_paused = row.is_paused,
                p.is_active = row.is_active,
                p.owners = row.owners,
                p.tags = row.tags,
                p.fileloc = row.fileloc
            WITH p
            MATCH (pl:Platform {id: 'platform:airflow'})
            MERGE (p)-[:BELONGS_TO_PLATFORM]->(pl)
            """,
            rows=[
                {
                    "id": d.id,
                    "dag_id": d.dag_id,
                    "name": d.name,
                    "description": d.description,
                    "schedule": d.schedule,
                    "is_paused": d.is_paused,
                    "is_active": d.is_active,
                    "owners": d.owners,
                    "tags": d.tags,
                    "fileloc": d.fileloc,
                }
                for d in bundle.dags
            ],
        )

    if bundle.tasks:
        driver.execute_query(
            """
            UNWIND $rows AS row
            MERGE (t:Task {id: row.id})
            SET t.task_id = row.task_id,
                t.dag_id = row.dag_id,
                t.pipeline_id = row.pipeline_id,
                t.name = row.name,
                t.platform = 'airflow',
                t.operator = row.operator,
                t.description = row.description,
                t.trigger_rule = row.trigger_rule,
                t.retries = row.retries
            WITH t, row
            MATCH (p:Pipeline {id: row.pipeline_id})
            MERGE (p)-[:CONTAINS_TASK]->(t)
            """,
            rows=[
                {
                    "id": t.id,
                    "task_id": t.task_id,
                    "dag_id": t.dag_id,
                    "pipeline_id": t.pipeline_id,
                    "name": t.name,
                    "operator": t.operator,
                    "description": t.description,
                    "trigger_rule": t.trigger_rule,
                    "retries": t.retries,
                }
                for t in bundle.tasks
            ],
        )

    if bundle.dependencies:
        driver.execute_query(
            """
            UNWIND $rows AS row
            MATCH (up:Task {id: row.up})
            MATCH (down:Task {id: row.down})
            MERGE (up)-[:DEPENDS_ON_TASK]->(down)
            """,
            rows=[{"up": d.upstream_task_id, "down": d.downstream_task_id} for d in bundle.dependencies],
        )

    if bundle.runs:
        driver.execute_query(
            """
            UNWIND $rows AS row
            MERGE (r:PipelineRun {id: row.id})
            SET r.run_id = row.run_id,
                r.dag_id = row.dag_id,
                r.pipeline_id = row.pipeline_id,
                r.platform = 'airflow',
                r.status = row.status,
                r.execution_date = row.execution_date,
                r.start_time = row.start_time,
                r.end_time = row.end_time,
                r.duration_ms = row.duration_ms,
                r.external_trigger = row.external_trigger,
                r.error_message = row.error_message,
                r.source = row.source
            WITH r, row
            MATCH (p:Pipeline {id: row.pipeline_id})
            MERGE (p)-[:HAS_RUN]->(r)
            """,
            rows=[
                {
                    "id": r.id,
                    "run_id": r.run_id,
                    "dag_id": r.dag_id,
                    "pipeline_id": r.pipeline_id,
                    "status": r.status,
                    "execution_date": r.execution_date,
                    "start_time": r.start_time,
                    "end_time": r.end_time,
                    "duration_ms": r.duration_ms,
                    "external_trigger": r.external_trigger,
                    "error_message": r.error_message,
                    "source": r.source,
                }
                for r in bundle.runs
            ],
        )

    if bundle.task_instances:
        driver.execute_query(
            """
            UNWIND $rows AS row
            MATCH (r:PipelineRun {id: row.pipeline_run_id})
            MATCH (t:Task {id: row.task_node_id})
            MERGE (r)-[rel:EXECUTED_TASK]->(t)
            SET rel.status = row.status,
                rel.start_time = row.start_time,
                rel.end_time = row.end_time,
                rel.duration_ms = row.duration_ms,
                rel.try_number = row.try_number,
                rel.error_message = row.error_message
            """,
            rows=[
                {
                    "pipeline_run_id": ti.pipeline_run_id,
                    "task_node_id": ti.task_node_id,
                    "status": ti.status,
                    "start_time": ti.start_time,
                    "end_time": ti.end_time,
                    "duration_ms": ti.duration_ms,
                    "try_number": ti.try_number,
                    "error_message": ti.error_message,
                }
                for ti in bundle.task_instances
            ],
        )

    _link_dataset_edges(
        driver,
        [
            {
                "job_node_id": e.task_node_id,
                "owner_node_id": f"airflow:dag:{e.dag_id}",
                "role": e.role,
                "dataset": e.dataset,
                "schema_fields": e.schema_fields,
                "description": e.description,
                "evidence": e.evidence,
            }
            for e in bundle.dataset_edges
        ],
        job_label="Task",
        owner_label="Pipeline",
    )

    return {
        "pipelines": len(bundle.dags),
        "tasks": len(bundle.tasks),
        "runs": len(bundle.runs),
        "dataset_edges": len(bundle.dataset_edges),
    }


def write_spark_bundle(driver: Driver, bundle: SparkMetadataBundle) -> dict[str, int]:
    """Idempotently persist Spark applications, jobs, Airflow links, and dataset edges."""
    ensure_unified_schema(driver)
    ensure_platform(driver, "platform:spark", "Apache Spark", "processing")

    if bundle.applications:
        driver.execute_query(
            """
            UNWIND $rows AS row
            MERGE (a:SparkApplication {id: row.id})
            SET a.app_id = row.app_id,
                a.name = row.name,
                a.platform = 'spark',
                a.master = row.master,
                a.status = row.status,
                a.start_time = row.start_time,
                a.end_time = row.end_time,
                a.duration_ms = row.duration_ms,
                a.spark_version = row.spark_version,
                a.namespace = row.namespace,
                a.parent_airflow_task_id = row.parent_airflow_task_id
            WITH a
            MATCH (pl:Platform {id: 'platform:spark'})
            MERGE (a)-[:BELONGS_TO_PLATFORM]->(pl)
            """,
            rows=[
                {
                    "id": a.id,
                    "app_id": a.app_id,
                    "name": a.name,
                    "master": a.master,
                    "status": a.status,
                    "start_time": a.start_time,
                    "end_time": a.end_time,
                    "duration_ms": a.duration_ms,
                    "spark_version": a.spark_version,
                    "namespace": a.namespace,
                    "parent_airflow_task_id": a.parent_airflow_task_id,
                }
                for a in bundle.applications
            ],
        )

        # Link Airflow Task -> SparkApplication when parent facet exists
        linked = [a for a in bundle.applications if a.parent_airflow_task_id]
        if linked:
            driver.execute_query(
                """
                UNWIND $rows AS row
                MATCH (t:Task {id: row.task_id})
                MATCH (a:SparkApplication {id: row.app_id})
                MERGE (t)-[:EXECUTES]->(a)
                """,
                rows=[{"task_id": a.parent_airflow_task_id, "app_id": a.id} for a in linked],
            )

    if bundle.jobs:
        driver.execute_query(
            """
            UNWIND $rows AS row
            MERGE (j:SparkJob {id: row.id})
            SET j.job_id = row.job_id,
                j.application_id = row.application_id,
                j.name = row.name,
                j.platform = 'spark',
                j.status = row.status,
                j.start_time = row.start_time,
                j.end_time = row.end_time,
                j.duration_ms = row.duration_ms,
                j.description = row.description,
                j.sql = row.sql,
                j.error_message = row.error_message,
                j.parent_airflow_task_id = row.parent_airflow_task_id
            WITH j, row
            MATCH (a:SparkApplication {id: row.application_id})
            MERGE (a)-[:CONTAINS_JOB]->(j)
            """,
            rows=[
                {
                    "id": j.id,
                    "job_id": j.job_id,
                    "application_id": j.application_id,
                    "name": j.name,
                    "status": j.status,
                    "start_time": j.start_time,
                    "end_time": j.end_time,
                    "duration_ms": j.duration_ms,
                    "description": j.description,
                    "sql": j.sql,
                    "error_message": j.error_message,
                    "parent_airflow_task_id": j.parent_airflow_task_id,
                }
                for j in bundle.jobs
            ],
        )

        linked_jobs = [j for j in bundle.jobs if j.parent_airflow_task_id]
        if linked_jobs:
            driver.execute_query(
                """
                UNWIND $rows AS row
                MATCH (t:Task {id: row.task_id})
                MATCH (j:SparkJob {id: row.job_id})
                MERGE (t)-[:EXECUTES]->(j)
                """,
                rows=[{"task_id": j.parent_airflow_task_id, "job_id": j.id} for j in linked_jobs],
            )

    _link_dataset_edges(
        driver,
        [
            {
                "job_node_id": e.job_node_id,
                "owner_node_id": e.application_id,
                "role": e.role,
                "dataset": e.dataset,
                "schema_fields": e.schema_fields,
                "description": e.description,
                "evidence": e.evidence,
            }
            for e in bundle.dataset_edges
        ],
        job_label="SparkJob",
        owner_label="SparkApplication",
    )

    return {
        "applications": len(bundle.applications),
        "jobs": len(bundle.jobs),
        "dataset_edges": len(bundle.dataset_edges),
    }


def write_openlineage_events(driver: Driver, events: list[NormalizedEvent]) -> dict[str, int]:
    """Route normalized OpenLineage events into Airflow/Spark graph bundles and write idempotently."""
    from integrations.airflow.models import AirflowMetadataBundle
    from integrations.airflow.parser import merge_airflow_openlineage
    from integrations.spark.models import SparkMetadataBundle
    from integrations.spark.parser import merge_spark_openlineage

    airflow_events = [e for e in events if e.platform == "airflow"]
    spark_events = [e for e in events if e.platform == "spark"]
    out = {"airflow_events": len(airflow_events), "spark_events": len(spark_events)}

    if airflow_events:
        ab = merge_airflow_openlineage(AirflowMetadataBundle(), airflow_events)
        out["airflow"] = write_airflow_bundle(driver, ab)
    if spark_events:
        sb = merge_spark_openlineage(SparkMetadataBundle(), spark_events)
        out["spark"] = write_spark_bundle(driver, sb)
    return out


def unified_counts(driver: Driver) -> dict[str, int]:
    """Return counts of cross-platform nodes, runs, failures, and lineage edges."""
    ensure_unified_schema(driver)
    rec = driver.execute_query(
        """
        CALL () { MATCH (n:Pipeline) RETURN count(n) AS pipelines }
        CALL () { MATCH (n:Task) RETURN count(n) AS tasks }
        CALL () { MATCH (n:PipelineRun) RETURN count(n) AS pipeline_runs }
        CALL () { MATCH (n:PipelineRun) WHERE n.status IN ['failed', 'aborted'] RETURN count(n) AS failed_runs }
        CALL () { MATCH (n:SparkApplication) RETURN count(n) AS spark_applications }
        CALL () { MATCH (n:SparkJob) RETURN count(n) AS spark_jobs }
        CALL () { MATCH (n:SparkJob) WHERE n.status IN ['failed', 'aborted'] RETURN count(n) AS failed_spark_jobs }
        CALL () { MATCH (n:Dataset) RETURN count(n) AS datasets }
        CALL () { MATCH ()-[r:READS|WRITES|PRODUCES|CONSUMES|FEEDS|EXECUTES|CONTAINS_TASK|DEPENDS_ON_TASK]->() RETURN count(r) AS lineage_edges }
        RETURN pipelines, tasks, pipeline_runs, failed_runs, spark_applications,
               spark_jobs, failed_spark_jobs, datasets, lineage_edges
        """
    ).records[0]
    out = dict(rec)
    out["recent_failures"] = out["failed_runs"] + out["failed_spark_jobs"]
    return out


_ALLOWED_LABELS = {"Table", "Dataset", "Pipeline", "Task", "SparkApplication", "SparkJob", "Dashboard", "Metric"}


def _fetch_node_meta(driver: Driver, node_ids: list[str]) -> dict[str, dict[str, Any]]:
    if not node_ids:
        return {}
    records = driver.execute_query(
        """
        MATCH (n) WHERE n.id IN $ids
        RETURN n.id AS id, labels(n)[0] AS type,
               coalesce(n.label, n.name, n.id) AS name,
               coalesce(n.platform, CASE WHEN n:Table OR n:Dashboard OR n:Metric THEN 'dbt' ELSE '' END) AS platform,
               coalesce(n.kind, toLower(labels(n)[0])) AS kind,
               n.status AS status,
               coalesce(n.description, n.ai_description, '') AS description,
               n.namespace AS namespace,
               n.schema AS schema
        """,
        ids=node_ids,
    ).records
    return {
        r["id"]: {
            "id": r["id"],
            "name": r["name"],
            "type": str(r["type"]).lower(),
            "platform": r["platform"] or "unknown",
            "kind": r["kind"],
            "status": r["status"],
            "description": r["description"],
            "namespace": r["namespace"],
            "schema": r["schema"],
        }
        for r in records
    }


def _one_hop_upstream(driver: Driver, node_id: str) -> list[tuple[str, str]]:
    """Return `(upstream_node_id, rel_type)` in causal upstream -> node order."""
    records = driver.execute_query(
        """
        MATCH (x {id: $id})
        CALL (x) {
            MATCH (p)-[:FEEDS]->(x) RETURN p.id AS nid, 'FEEDS' AS rel
            UNION
            MATCH (p)-[:WRITES]->(x) RETURN p.id AS nid, 'WRITES' AS rel
            UNION
            MATCH (p)-[:PRODUCES]->(x) WHERE p:Pipeline OR p:SparkApplication RETURN p.id AS nid, 'PRODUCES' AS rel
            UNION
            MATCH (x)-[:READS]->(d) WHERE d:Table OR d:Dataset RETURN d.id AS nid, 'READS' AS rel
            UNION
            MATCH (x)-[:CONSUMES]->(d) WHERE d:Table OR d:Dataset RETURN d.id AS nid, 'CONSUMES' AS rel
            UNION
            MATCH (p:Pipeline)-[:CONTAINS_TASK]->(x) RETURN p.id AS nid, 'CONTAINS_TASK' AS rel
            UNION
            MATCH (a:SparkApplication)-[:CONTAINS_JOB]->(x) RETURN a.id AS nid, 'CONTAINS_JOB' AS rel
            UNION
            MATCH (t:Task)-[:EXECUTES]->(x) RETURN t.id AS nid, 'EXECUTES' AS rel
            UNION
            MATCH (t1:Task)-[:DEPENDS_ON_TASK]->(x) RETURN t1.id AS nid, 'DEPENDS_ON_TASK' AS rel
        }
        RETURN DISTINCT nid, rel
        """,
        id=node_id,
    ).records
    return [(r["nid"], r["rel"]) for r in records if r["nid"]]


def _one_hop_downstream(driver: Driver, node_id: str) -> list[tuple[str, str]]:
    """Return `(downstream_node_id, rel_type)` in causal node -> downstream order."""
    records = driver.execute_query(
        """
        MATCH (x {id: $id})
        CALL (x) {
            MATCH (x)-[:FEEDS]->(c) RETURN c.id AS nid, 'FEEDS' AS rel
            UNION
            MATCH (x)-[:WRITES]->(d) WHERE d:Table OR d:Dataset RETURN d.id AS nid, 'WRITES' AS rel
            UNION
            MATCH (x)-[:PRODUCES]->(d) WHERE d:Table OR d:Dataset RETURN d.id AS nid, 'PRODUCES' AS rel
            UNION
            MATCH (j)-[:READS]->(x) WHERE j:Task OR j:SparkJob RETURN j.id AS nid, 'READS' AS rel
            UNION
            MATCH (o)-[:CONSUMES]->(x) WHERE o:Pipeline OR o:SparkApplication RETURN o.id AS nid, 'CONSUMES' AS rel
            UNION
            MATCH (x)-[:CONTAINS_TASK]->(t:Task) RETURN t.id AS nid, 'CONTAINS_TASK' AS rel
            UNION
            MATCH (x)-[:CONTAINS_JOB]->(j:SparkJob) RETURN j.id AS nid, 'CONTAINS_JOB' AS rel
            UNION
            MATCH (x)-[:EXECUTES]->(s) RETURN s.id AS nid, 'EXECUTES' AS rel
            UNION
            MATCH (x)-[:DEPENDS_ON_TASK]->(t2:Task) RETURN t2.id AS nid, 'DEPENDS_ON_TASK' AS rel
        }
        RETURN DISTINCT nid, rel
        """,
        id=node_id,
    ).records
    return [(r["nid"], r["rel"]) for r in records if r["nid"]]


def traverse_cross_platform(
    driver: Driver,
    start_id: str,
    direction: str = "both",
    max_depth: int = 6,
    max_nodes: int = 80,
) -> dict[str, Any]:
    """Bounded BFS traversal across Airflow, Spark, Dataset, and dbt nodes."""
    visited: dict[str, dict[str, Any]] = {}  # id -> {"distance": int, "side": str}
    edges: set[tuple[str, str, str]] = set()  # (source_id, target_id, rel_type)

    def bfs(side: str, hop_fn) -> list[dict[str, Any]]:
        queue: list[tuple[str, int]] = [(start_id, 0)]
        seen_side: dict[str, int] = {start_id: 0}
        discovered: list[tuple[str, int]] = []
        while queue and len(seen_side) < max_nodes:
            cur, depth = queue.pop(0)
            if depth >= max_depth:
                continue
            for nxt, rel in hop_fn(driver, cur):
                if side == "upstream":
                    edges.add((nxt, cur, rel))
                else:
                    edges.add((cur, nxt, rel))
                if nxt not in seen_side:
                    seen_side[nxt] = depth + 1
                    discovered.append((nxt, depth + 1))
                    queue.append((nxt, depth + 1))
                    visited.setdefault(nxt, {"distance": depth + 1, "side": side})
        return [{"id": nid, "distance": dist} for nid, dist in discovered]

    up_list = bfs("upstream", _one_hop_upstream) if direction in ("upstream", "both") else []
    down_list = bfs("downstream", _one_hop_downstream) if direction in ("downstream", "both") else []

    all_ids = [start_id] + [x["id"] for x in up_list] + [x["id"] for x in down_list]
    meta = _fetch_node_meta(driver, list(dict.fromkeys(all_ids)))

    def enrich_list(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        out = []
        for item in items:
            m = meta.get(item["id"])
            if m:
                out.append({**m, "distance": item["distance"]})
        out.sort(key=lambda x: (x["distance"], x["platform"], x["name"]))
        return out

    return {
        "center": meta.get(start_id),
        "upstream": enrich_list(up_list),
        "downstream": enrich_list(down_list),
        "edges": [
            {
                "source": meta[s]["name"] if s in meta else s,
                "target": meta[t]["name"] if t in meta else t,
                "source_id": s,
                "target_id": t,
                "relationship": r,
            }
            for s, t, r in sorted(edges)
            if s in meta and t in meta
        ],
    }

