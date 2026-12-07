"""Tests for unified graph writing, idempotency, and cross-platform reconciliation."""

from ingestion.dataset_identity import dbt_table_identity, normalize_dataset_identity
from ingestion.unified_graph import write_airflow_bundle, write_spark_bundle
from integrations.airflow.models import AirflowDag, AirflowMetadataBundle, AirflowTask, AirflowTaskDependency
from integrations.spark.models import SparkApplicationRecord, SparkDatasetEdge, SparkJobNode, SparkMetadataBundle


class _FakeResult:
    def __init__(self, records=None):
        self.records = records or []


class _RecordingDriver:
    """In-memory query recorder verifying parameterized Cypher & MERGE idempotency."""

    def __init__(self, table_rows=None):
        self.calls: list[tuple[str, dict]] = []
        self.table_rows = table_rows or []

    def execute_query(self, query: str, **params):
        self.calls.append((query, params))
        if "MATCH (t:Table)" in query and "RETURN t.id AS id" in query:
            return _FakeResult(self.table_rows)
        return _FakeResult([])


def test_write_airflow_bundle_uses_merge_and_parameterized_queries():
    drv = _RecordingDriver()
    bundle = AirflowMetadataBundle(
        dags=[AirflowDag(id="airflow:dag:demo", dag_id="demo", name="demo")],
        tasks=[
            AirflowTask(id="airflow:task:demo.t1", dag_id="demo", pipeline_id="airflow:dag:demo", task_id="t1", name="demo.t1"),
            AirflowTask(id="airflow:task:demo.t2", dag_id="demo", pipeline_id="airflow:dag:demo", task_id="t2", name="demo.t2"),
        ],
        dependencies=[AirflowTaskDependency("airflow:task:demo.t1", "airflow:task:demo.t2")],
    )
    res = write_airflow_bundle(drv, bundle)  # type: ignore[arg-type]
    assert res == {"pipelines": 1, "tasks": 2, "runs": 0, "dataset_edges": 0}
    queries = "\n".join(q for q, _ in drv.calls)
    assert "MERGE (p:Pipeline" in queries
    assert "MERGE (t:Task" in queries
    assert "MERGE (up)-[:DEPENDS_ON_TASK]->(down)" in queries
    assert "CREATE (" not in queries  # never raw CREATE for entities


def test_write_spark_bundle_matches_existing_dbt_table_and_keeps_unresolved_separate():
    dbt_ident = dbt_table_identity(database="jaffle_shop", schema="main", relation="raw_orders", adapter="duckdb")
    drv = _RecordingDriver(
        table_rows=[
            {
                "id": "seed.jaffle_shop.raw_orders",
                "name": "raw_orders",
                "relation": "raw_orders",
                "database": dbt_ident.database,
                "schema": dbt_ident.schema,
                "platform": dbt_ident.platform,
                "canonical_id": dbt_ident.canonical_id,
                "namespace": dbt_ident.namespace,
            }
        ]
    )
    bundle = SparkMetadataBundle(
        applications=[
            SparkApplicationRecord(
                id="spark:app:enrich",
                app_id="app-1",
                name="enrich",
                status="success",
                parent_airflow_task_id="airflow:task:demo.t1",
            )
        ],
        jobs=[
            SparkJobNode(
                id="spark:job:enrich:j1",
                application_id="spark:app:enrich",
                job_id="j1",
                name="enrich.j1",
                status="success",
                parent_airflow_task_id="airflow:task:demo.t1",
            )
        ],
        dataset_edges=[
            SparkDatasetEdge(
                job_node_id="spark:job:enrich:j1",
                application_id="spark:app:enrich",
                role="input",
                dataset=normalize_dataset_identity("file://local", "/data/raw_orders_events.csv"),
            ),
            SparkDatasetEdge(
                job_node_id="spark:job:enrich:j1",
                application_id="spark:app:enrich",
                role="output",
                dataset=normalize_dataset_identity("duckdb://local/jaffle_shop", "main.raw_orders"),
            ),
        ],
    )
    res = write_spark_bundle(drv, bundle)  # type: ignore[arg-type]
    assert res == {"applications": 1, "jobs": 1, "dataset_edges": 2}
    queries_and_params = drv.calls
    # Output matched dbt Table `seed.jaffle_shop.raw_orders`, so WRITES targets `:Table` directly!
    table_writes = [p for q, p in queries_and_params if "MATCH (t:Table {id: row.target_id})" in q and "WRITES" in q]
    assert table_writes and table_writes[0]["rows"][0]["target_id"] == "seed.jaffle_shop.raw_orders"
    # Input CSV did not match a dbt Table, so it creates an unresolved `:Dataset` node!
    ds_creates = [p for q, p in queries_and_params if "MERGE (d:Dataset {id: row.id})" in q]
    assert ds_creates and ds_creates[0]["rows"][0]["match_status"] == "unresolved"
