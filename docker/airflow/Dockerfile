FROM apache/airflow:2.10.4-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends curl openjdk-17-jre-headless procps && rm -rf /var/lib/apt/lists/*
RUN python -m venv /opt/dbt-venv && /opt/dbt-venv/bin/pip install --no-cache-dir "dbt-core>=1.12.7" "dbt-duckdb>=1.11.1"
USER airflow

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.4/constraints-3.11.txt" \
    "apache-airflow-providers-openlineage>=1.12.0,<2.0.0" \
    "httpx>=0.27.0" && \
    pip install --no-cache-dir --no-deps "pyspark==3.5.3" "py4j==0.10.9.7"
