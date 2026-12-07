"""Konan end-to-end demonstration Airflow DAG:
Airflow DAG -> Spark enrichment job -> dbt Jaffle Shop transformation -> Konan sync.
"""

from __future__ import annotations

import os
import subprocess
from datetime import datetime
from pathlib import Path
from urllib import request as urllib_request

from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

KONAN_DATA_DIR = Path(os.environ.get("KONAN_DATA_DIR", "/opt/konan/data"))
KONAN_DEMO_DIR = Path(os.environ.get("KONAN_DEMO_DIR", "/opt/konan/demo"))
KONAN_API_URL = os.environ.get("KONAN_API_URL", "http://konan-backend:8000").rstrip("/")
KONAN_API_KEY = os.environ.get("KONAN_API_KEY", "").strip()
SPARK_MASTER_URL = os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077")

RAW_ORDERS_DS = Dataset(f"file://{KONAN_DEMO_DIR}/data/raw_orders_events.csv")
RAW_CUSTOMERS_DS = Dataset(f"file://{KONAN_DEMO_DIR}/data/raw_customers_events.csv")
STAGED_ORDERS_DS = Dataset("duckdb://local/jaffle_shop/main.raw_orders")


def _validate_raw_landing() -> None:
    for fname in ("raw_orders_events.csv", "raw_customers_events.csv"):
        path = KONAN_DEMO_DIR / "data" / fname
        if not path.exists() or path.stat().st_size == 0:
            raise FileNotFoundError(f"Missing or empty landing dataset: {path}")


def _sync_konan() -> None:
    for integration in ("airflow", "spark"):
        req = urllib_request.Request(
            f"{KONAN_API_URL}/api/integrations/{integration}/sync",
            data=b"{}",
            headers={"Content-Type": "application/json", **({"X-API-Key": KONAN_API_KEY} if KONAN_API_KEY else {})},
            method="POST",
        )
        with urllib_request.urlopen(req, timeout=15) as resp:
            if resp.status >= 400:
                raise RuntimeError(f"Konan sync failed for {integration}: HTTP {resp.status}")


def _run_dbt_if_present() -> None:
    jaffle_dir = KONAN_DATA_DIR / "jaffle_shop"
    if not (jaffle_dir / "dbt_project.yml").exists():
        return
    dbt_bin = "/opt/dbt-venv/bin/dbt" if Path("/opt/dbt-venv/bin/dbt").exists() else "dbt"
    subprocess.run([dbt_bin, "build", "--profiles-dir", "."], cwd=jaffle_dir, check=True)
    subprocess.run([dbt_bin, "docs", "generate", "--profiles-dir", "."], cwd=jaffle_dir, check=True)


with DAG(
    dag_id="konan_ecommerce_pipeline",
    description="Orchestrates raw landing checks, Spark order enrichment, dbt jaffle_shop build, and Konan sync.",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["konan", "demo", "spark", "dbt"],
) as dag:
    validate_raw_sources = PythonOperator(
        task_id="validate_raw_sources",
        python_callable=_validate_raw_landing,
        outlets=[RAW_ORDERS_DS, RAW_CUSTOMERS_DS],
    )

    spark_enrich_orders = BashOperator(
        task_id="spark_enrich_orders",
        bash_command=(
            f"spark-submit --master {SPARK_MASTER_URL} "
            f"{KONAN_DEMO_DIR}/spark/process_orders.py"
        ),
        append_env=True,
        env={
            "AIRFLOW_CTX_DAG_ID": "{{ dag.dag_id }}",
            "AIRFLOW_CTX_TASK_ID": "{{ task.task_id }}",
            "AIRFLOW_CTX_DAG_RUN_ID": "{{ run_id }}",
            "KONAN_DEMO_DIR": str(KONAN_DEMO_DIR),
            "KONAN_API_URL": KONAN_API_URL,
            "KONAN_API_KEY": KONAN_API_KEY,
            "SPARK_MASTER_URL": SPARK_MASTER_URL,
            "OPENLINEAGE_EVENTS_DIR": str(KONAN_DATA_DIR / "openlineage"),
        },
        inlets=[RAW_ORDERS_DS, RAW_CUSTOMERS_DS],
        outlets=[STAGED_ORDERS_DS],
    )

    dbt_build_jaffle_shop = PythonOperator(
        task_id="dbt_build_jaffle_shop",
        python_callable=_run_dbt_if_present,
        inlets=[STAGED_ORDERS_DS],
    )

    sync_konan_metadata = PythonOperator(
        task_id="sync_konan_metadata",
        python_callable=_sync_konan,
    )

    validate_raw_sources >> spark_enrich_orders >> dbt_build_jaffle_shop >> sync_konan_metadata
