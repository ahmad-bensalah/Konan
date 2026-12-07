# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Users

Data engineers who run Apache Airflow, Apache Spark and dbt Core. They use Konan at a desk, often while debugging a broken pipeline or a wrong dashboard, or before a change, to check what it would break. They know SQL and the three tools, and they want facts fast.

## Product Purpose

Konan joins Airflow, Spark and dbt metadata into one Neo4j lineage graph, down to the column. An engineer can follow a problem across all three tools in one place: where a number comes from, what breaks if a column goes, which run failed, and where personal data flows. Success means the cause of a problem is found in minutes, not by opening three tools.

## Positioning

Cross-platform lineage at column level, with answers grounded only in the graph. The copilot shows the path it followed as a diagram and says when the graph has no answer. Datasets are never merged on a bare table name.

## Operating Context

- Web UI served by the FastAPI backend: Copilot (questions and diagrams), Unified map, Integrations (connection and sync), Executions (Airflow runs and Spark jobs).
- The same graph is exposed to AI assistants through an MCP server with 11 read-only tools.
- Runs locally with Docker Compose next to Airflow, Spark and Neo4j.

## Capabilities and Constraints

- Plain HTML, CSS and JavaScript in `ui/`, no framework or build step.
- UI text in English and French.
- Light and dark themes.
- The copilot and AI enrichment need Azure OpenAI. Ingestion, the map, sync and executions work without it.
- Element IDs in `ui/index.html` are used by `ui/app.js` and by `assets/src/screenshots.py`.

## Brand Commitments

- Name: Konan.
- Logo: a detective's magnifying glass with a red bow tie, looking at a three-node lineage path (`assets/konan-logo.svg`).
- Platform colors in the graph: indigo for Airflow, amber for Spark, teal for dbt.

## Evidence on Hand

- Evaluation on 34 questions: `evaluation/results/2026-11-29_105929/summary.md` (GraphRAG 0.97 exact context recall against 0.41 to 0.56 for plain RAG).
- Demo: jaffle_shop dbt project, the `konan_ecommerce_pipeline` Airflow DAG and the `konan_spark_orders_enrichment` Spark app.
- No users, testimonials or adoption figures exist. Do not invent them.

## Product Principles

1. Facts over talk. Every answer points to the graph path it came from.
2. Say what is unknown. An unresolved dataset or a question the graph cannot answer is shown as such.
3. One place for three tools. Airflow, Spark and dbt are equal citizens in every view.
4. Safe by default. Personal values never leave the system, and write actions are guarded.
