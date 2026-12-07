"""Konan demonstration PySpark job: reads raw CSV landing datasets, transforms orders,
writes curated warehouse output, and emits OpenLineage metadata.

Run inside Spark container or via Airflow:
    spark-submit \
      --master spark://spark-master:7077 \
      --packages io.openlineage:openlineage-spark_2.12:1.24.2 \
      /opt/konan/demo/spark/process_orders.py
"""

from __future__ import annotations

import contextlib
import json
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib import request as urllib_request
from urllib.error import URLError

APP_NAME = "konan_spark_orders_enrichment"
BASE_DIR = Path(os.environ.get("KONAN_DEMO_DIR", Path(__file__).resolve().parent.parent))
RAW_ORDERS = BASE_DIR / "data" / "raw_orders_events.csv"
RAW_CUSTOMERS = BASE_DIR / "data" / "raw_customers_events.csv"
OUT_DIR = BASE_DIR / "data" / "warehouse" / "raw_orders"
OUT_ENRICHED = BASE_DIR / "data" / "warehouse" / "spark_orders_enriched"
EVENTS_DIR = Path(os.environ.get("OPENLINEAGE_EVENTS_DIR", BASE_DIR.parent / "data" / "openlineage"))
KONAN_API_URL = os.environ.get("KONAN_API_URL", "").strip().rstrip("/")
KONAN_API_KEY = os.environ.get("KONAN_API_KEY", "").strip()


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _emit_openlineage(event: dict) -> None:
    sent_http = False
    if KONAN_API_URL:
        req = urllib_request.Request(
            f"{KONAN_API_URL}/api/openlineage/events",
            data=json.dumps(event).encode("utf-8"),
            headers={"Content-Type": "application/json", **({"X-API-Key": KONAN_API_KEY} if KONAN_API_KEY else {})},
            method="POST",
        )
        try:
            with urllib_request.urlopen(req, timeout=5):
                sent_http = True
        except (URLError, OSError):
            pass
    try:
        EVENTS_DIR.mkdir(parents=True, exist_ok=True)
        target = EVENTS_DIR / "spark_events.jsonl"
        with target.open("a", encoding="utf-8") as f:
            f.write(json.dumps(event) + "\n")
        with contextlib.suppress(OSError):
            os.chmod(target, 0o666)
    except OSError:
        if not sent_http:
            raise


def _build_event(
    event_type: str,
    run_id: str,
    *,
    error_message: str = "",
) -> dict:
    dag_id = os.environ.get("AIRFLOW_CTX_DAG_ID", "").strip()
    task_id = os.environ.get("AIRFLOW_CTX_TASK_ID", "").strip()
    parent_run_id = os.environ.get("AIRFLOW_CTX_DAG_RUN_ID", "").strip() or run_id
    run_facets: dict = {
        "processing_engine": {"_producer": "konan-spark-demo", "_schemaURL": "", "name": "spark", "version": "3.5.3"},
    }
    if dag_id and task_id:
        run_facets["parent"] = {
            "_producer": "konan-spark-demo",
            "_schemaURL": "",
            "run": {"runId": parent_run_id},
            "job": {"namespace": os.environ.get("AIRFLOW__OPENLINEAGE__NAMESPACE", "airflow-local"), "name": f"{dag_id}.{task_id}"},
        }
    if error_message:
        run_facets["errorMessage"] = {
            "_producer": "konan-spark-demo",
            "_schemaURL": "",
            "message": error_message,
            "programmingLanguage": "PYTHON",
        }

    return {
        "eventType": event_type,
        "eventTime": _now_iso(),
        "producer": "https://github.com/konan/spark-demo",
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json",
        "run": {"runId": run_id, "facets": run_facets},
        "job": {
            "namespace": os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077"),
            "name": f"{APP_NAME}.enrich_orders",
            "facets": {
                "jobType": {
                    "_producer": "konan-spark-demo",
                    "_schemaURL": "",
                    "processingType": "BATCH",
                    "integration": "SPARK",
                    "jobType": "SPARK_JOB",
                },
                "documentation": {
                    "_producer": "konan-spark-demo",
                    "_schemaURL": "",
                    "description": "Reads raw CSV order and customer events, normalizes currencies, and writes staged warehouse datasets.",
                },
                "spark_properties": {
                    "spark.app.name": APP_NAME,
                    "spark.master": os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077"),
                },
            },
        },
        "inputs": [
            {
                "namespace": "file://local",
                "name": str(RAW_ORDERS),
                "facets": {
                    "dataSource": {"name": "raw_landing", "uri": f"file://{RAW_ORDERS}"},
                    "schema": {
                        "fields": [
                            {"name": "id", "type": "integer"},
                            {"name": "user_id", "type": "integer"},
                            {"name": "order_date", "type": "date"},
                            {"name": "status", "type": "string"},
                            {"name": "amount_cents", "type": "integer"},
                        ]
                    },
                },
            },
            {
                "namespace": "file://local",
                "name": str(RAW_CUSTOMERS),
                "facets": {
                    "dataSource": {"name": "raw_landing", "uri": f"file://{RAW_CUSTOMERS}"},
                    "schema": {
                        "fields": [
                            {"name": "id", "type": "integer"},
                            {"name": "first_name", "type": "string"},
                            {"name": "last_name", "type": "string"},
                            {"name": "segment", "type": "string"},
                        ]
                    },
                },
            },
        ],
        "outputs": [
            {
                "namespace": "duckdb://local/jaffle_shop",
                "name": "main.raw_orders",
                "facets": {
                    "dataSource": {"name": "jaffle_shop", "uri": "duckdb://local/jaffle_shop/main.raw_orders"},
                    "schema": {
                        "fields": [
                            {"name": "id", "type": "integer"},
                            {"name": "user_id", "type": "integer"},
                            {"name": "order_date", "type": "date"},
                            {"name": "status", "type": "string"},
                        ]
                    },
                },
            },
            {
                "namespace": "duckdb://local/jaffle_shop",
                "name": "main.spark_orders_enriched",
                "facets": {
                    "dataSource": {"name": "jaffle_shop", "uri": "duckdb://local/jaffle_shop/main.spark_orders_enriched"},
                    "schema": {
                        "fields": [
                            {"name": "order_id", "type": "integer"},
                            {"name": "customer_id", "type": "integer"},
                            {"name": "order_date", "type": "date"},
                            {"name": "status", "type": "string"},
                            {"name": "amount_usd", "type": "double"},
                            {"name": "customer_segment", "type": "string"},
                        ]
                    },
                },
            },
        ],
    }


def run() -> None:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    os.umask(0)
    run_id = str(uuid.uuid4())
    _emit_openlineage(_build_event("START", run_id))
    builder = (
        SparkSession.builder.appName(APP_NAME)
        .config("spark.hadoop.fs.permissions.umask-mode", "000")
    )
    if os.environ.get("ENABLE_OPENLINEAGE_SPARK_LISTENER", "").lower() in {"1", "true", "yes"}:
        builder = (
            builder.config("spark.extraListeners", "io.openlineage.spark.agent.OpenLineageSparkListener")
            .config("spark.openlineage.transport.type", "http" if KONAN_API_URL else "file")
            .config("spark.openlineage.transport.url", KONAN_API_URL or str(EVENTS_DIR / "spark_native.jsonl"))
            .config("spark.openlineage.transport.endpoint", "api/openlineage/events")
            .config("spark.openlineage.namespace", "spark-local")
        )
        if KONAN_API_URL and KONAN_API_KEY:
            builder = (
                builder.config("spark.openlineage.transport.auth.type", "api_key")
                .config("spark.openlineage.transport.auth.apiKey", KONAN_API_KEY)
            )
    spark = builder.getOrCreate()
    try:
        orders = spark.read.option("header", "true").option("inferSchema", "true").csv(str(RAW_ORDERS))
        customers = spark.read.option("header", "true").option("inferSchema", "true").csv(str(RAW_CUSTOMERS))

        staged_raw_orders = orders.select("id", "user_id", "order_date", "status").dropDuplicates(["id"])
        enriched = (
            orders.join(customers, orders.user_id == customers.id, "left")
            .select(
                orders.id.alias("order_id"),
                orders.user_id.alias("customer_id"),
                orders.order_date,
                orders.status,
                (F.col("amount_cents") / F.lit(100.0)).alias("amount_usd"),
                F.coalesce(customers.segment, F.lit("unknown")).alias("customer_segment"),
            )
        )

        OUT_DIR.parent.mkdir(parents=True, exist_ok=True)
        staged_raw_orders.write.mode("overwrite").parquet(str(OUT_DIR))
        enriched.write.mode("overwrite").parquet(str(OUT_ENRICHED))
        _emit_openlineage(_build_event("COMPLETE", run_id))
    except Exception as exc:
        _emit_openlineage(_build_event("FAIL", run_id, error_message=f"{type(exc).__name__}: {exc}"))
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    run()
