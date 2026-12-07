<p align="center">
  <img src="assets/konan-logo.svg" alt="Konan logo: a detective's magnifying glass with a red bow tie, looking at a lineage path of three nodes" width="168">
</p>

<h1 align="center">Konan</h1>

<p align="center">
  One lineage graph for Apache Airflow, Apache Spark and dbt Core,<br>
  with an AI copilot and an MCP server that answer from it.
</p>

<p align="center">
  <img src="https://img.shields.io/badge/python-3.13-3776AB?logo=python&logoColor=white" alt="Python 3.13">
  <img src="https://img.shields.io/badge/neo4j-5-4581C3?logo=neo4j&logoColor=white" alt="Neo4j 5">
  <img src="https://img.shields.io/badge/OpenLineage-events-6366F1" alt="OpenLineage">
  <img src="https://img.shields.io/badge/MCP-11%20read--only%20tools-0D9488" alt="MCP server">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-green" alt="MIT license"></a>
</p>

<p align="center">
  <a href="#a-monday-morning">Scenario</a>
  ·
  <a href="#architecture">Architecture</a>
  ·
  <a href="#ai-copilot-and-evaluation">Evaluation</a>
  ·
  <a href="#mcp-server">MCP server</a>
  ·
  <a href="#local-setup">Local setup</a>
</p>

<br>

A dashboard breaks. The cause is a dbt model, which reads a table written by a
Spark job, which an Airflow DAG scheduled. Each tool shows its own piece.
Konan joins the pieces into one Neo4j graph, down to the column, so one
question can follow the whole chain: where a number comes from, what breaks
if a column goes, which run failed, and where personal data flows.

## A Monday morning

<p align="center">
  <img src="assets/scenario.svg" alt="Three panels. Yasmine sees the sales dashboard shows no orders since Friday. Yasmine asks Konan why. Konan walks the graph upstream through dbt, Spark and Airflow, and names the Spark job that failed on Friday night. Yasmine reruns it and the dashboard is fixed by 9:15." width="900">
</p>

The names in the third panel come from the demo. `spark_enrich_orders` is a
task in the demo DAG `konan_ecommerce_pipeline`, and the dashboard is one the
demo dbt project declares. The Executions view lists every Airflow and Spark
run with its status, duration and error.

## Architecture

```mermaid
flowchart LR
    airflow["Apache Airflow<br/>REST API + OpenLineage"] --> norm
    spark["Apache Spark<br/>REST API + OpenLineage"] --> norm
    norm["OpenLineage normalizer<br/>dataset identity"] --> writer
    dbt["dbt Core<br/>manifest + catalog"] --> sqlglot["SQLGlot<br/>column lineage"]
    sqlglot --> writer["Unified graph writer"]
    writer --> neo4j[("Neo4j<br/>lineage graph")]
    neo4j --> api["FastAPI + web UI"]
    neo4j --> rag["GraphRAG copilot"]
    neo4j --> mcp["MCP server<br/>11 read-only tools"]
    neo4j -.-> enrich{{"AI enrichment<br/>descriptions, PII, vectors"}}

    classDef af fill:#c7d2fe,stroke:#4f46e5,color:#1b1b1b
    classDef sp fill:#fde68a,stroke:#d97706,color:#1b1b1b
    classDef db fill:#99f6e4,stroke:#0d9488,color:#1b1b1b
    classDef gr fill:#e0e7ff,stroke:#2e2f7a,color:#1b1b1b
    class airflow af
    class spark sp
    class dbt,sqlglot db
    class neo4j gr
```

Airflow and Spark reach Konan two ways. Their REST APIs give the structure
and the run history: DAGs, tasks, applications, jobs, statuses and errors.
Their OpenLineage events, sent over HTTP to `/api/openlineage/events` or
spooled to JSONL, give the datasets each run read and wrote. Events are stored
by key, so a resent event changes nothing.

dbt comes from `manifest.json` and `catalog.json`. SQLGlot parses each
compiled model and records, per output column, which input columns it came
from and how: copied, renamed, aggregated or derived. It also records the
columns a model only joins on or filters by. Those never appear in the
output, but dropping one still breaks the model.

## The graph

| Layer | Nodes | Relationships |
|---|---|---|
| dbt | `Table`, `Column`, `Test`, `Metric`, `Dashboard` | `HAS_COLUMN`, `FEEDS`, `FLOWS_TO`, `REFERENCES`, `JOINS_ON`, `FILTERS`, `TESTED_BY`, `COMPUTES` |
| Airflow | `Pipeline` (DAG), `Task`, `PipelineRun` | `CONTAINS_TASK`, `DEPENDS_ON_TASK`, `HAS_RUN`, `EXECUTED_TASK` |
| Spark | `SparkApplication`, `SparkJob` | `EXECUTES`, `CONTAINS_JOB` |
| Across | `Platform`, `Dataset` | `BELONGS_TO_PLATFORM`, `READS`, `WRITES`, `CONSUMES`, `PRODUCES` |

`DEPENDS_ON_TASK` is control flow: task B waits for task A. It is kept apart
from `READS` and `WRITES`, which are data flow. Mixing the two would make a
task look like it reads a table only because it runs after the task that
wrote it.

### Matching datasets across platforms

A Spark job writes `main.raw_orders`. A dbt model reads `raw_orders`. Konan
decides whether these are the same table using a canonical identity,
`platform://namespace/database.schema.table`. A match needs one of three
things: the same canonical ID; the same database, schema and relation; or the
same schema and relation with only one candidate. **A bare table name is never
enough.** `raw.orders` and `analytics.orders` stay two nodes.

A dataset that matches nothing stays a `Dataset` node with
`match_status = "unresolved"`. If a matching dbt table is imported later, it
is reconciled automatically.

## AI copilot and evaluation

The copilot answers in the language of the question, English or French, and
only from the graph. It finds starting nodes by vector search and by name,
then reads their neighbours in the graph: upstream paths, downstream impact,
tests, runs. It sends those facts to the model and returns the answer with a
diagram of the path it followed. If the graph has no answer, it says so.

It was evaluated on 34 questions written from the dbt SQL and `schema.yml`,
not from Konan's own answers. Three systems were compared, all with k = 3 and
`gpt-4.1-mini`:

- `rag_human`: plain RAG over the hand-written dbt docs.
- `rag_ai`: plain RAG over AI-enriched docs.
- `graphrag`: Konan.

| Metric | rag_human | rag_ai | graphrag |
|---|---|---|---|
| Exact context recall | 0.41 | 0.56 | **0.97** |
| Exact answer recall | 0.47 | 0.54 | **0.96** |
| Faithfulness (Ragas) | 0.67 | 0.77 | **0.93** |
| Context precision (Ragas) | 0.63 | 0.81 | **0.89** |
| Correct abstention | 1.00 | 1.00 | 1.00 |
| Forbidden hits | 0.00 | 0.00 | 0.00 |

The questions cover definitions, impact, origin and PII, plus three that the
graph cannot answer. The full run, per category, is in
[`evaluation/results/2026-11-29_105929/`](evaluation/results/2026-11-29_105929/summary.md).
Rerun it with `uv run python -m evaluation.run`. Full runs are tracked in
MLflow.

## MCP server

`uv run python -m mcp_server.server` starts a stdio MCP server, so Claude,
Cursor or VS Code can query the same graph.

| Tool | Answers |
|---|---|
| `search_tables` | Which tables and columns match a name or a meaning |
| `get_lineage` | Where a column comes from, step by step, with each transformation |
| `impact_analysis` | What breaks downstream: models, metrics, dashboards, joins |
| `explain_column` | What a column means, with a warning when its docs disagree with its SQL |
| `find_pii` | Which columns hold personal data, and which inherit it through lineage |
| `run_sql` | A read-only DuckDB query, with PII guarded (see [Safety](#safety)) |
| `search_pipelines` | Airflow DAGs and tasks, Spark apps and jobs, external datasets |
| `get_airflow_dag` | One DAG: tasks, dependencies, datasets, recent runs |
| `get_spark_application` | One Spark app: jobs, the Airflow task that ran it, datasets |
| `get_pipeline_runs` | Recent runs on either platform, filtered by status |
| `get_cross_platform_lineage` | Lineage up or down across Airflow, Spark, datasets and dbt |

```json
{
  "mcpServers": {
    "konan": {
      "command": "uv",
      "args": ["run", "--project", "/path/to/Konan", "python", "-m", "mcp_server.server"]
    }
  }
}
```

## Safety

An AI that can run SQL needs limits in code, not in the prompt. `run_sql`
checks every query with SQLGlot before DuckDB sees it:

1. One statement, and it must be a read: `SELECT`, `WITH` or `UNION`.
2. No functions that read files, the network or the environment
   (`read_csv`, `glob`, `getenv` and others), and no `FROM 'file.csv'`.
   Only known tables.
3. No personal data out. `SELECT *` is expanded first, then any column
   flagged as PII is refused, except inside `COUNT(...)`.
4. A `LIMIT` is added by wrapping the query.
5. DuckDB opens read-only with external access off.

Rule 3 fails closed. Only columns that AI enrichment has reviewed and marked
as non-PII can be returned. Before enrichment runs, only `COUNT(...)`
queries succeed.

The web API has an optional key. Set `KONAN_API_KEY` and the routes that
change data or cost money need it: import, project load and unload, Airflow
and Spark sync, OpenLineage ingestion, and `/api/ask`. Clients send it as
`Authorization: Bearer <key>`, which is what the OpenLineage HTTP transport
sends with `api_key` auth, or as `X-API-Key`. The Compose file passes the key
to the backend, Airflow and Spark. The web UI asks for it once. Read-only
routes stay open. With no key set, every route is open and the backend logs a
warning.

## Screenshots

<table>
  <tr>
    <td width="50%" valign="top">
      <b>Copilot</b><br>
      What is loaded, live status per platform, and suggested questions.<br><br>
      <img src="assets/screenshots/home.png" alt="Konan home screen with platform status and graph counts">
    </td>
    <td width="50%" valign="top">
      <b>Unified map</b><br>
      Airflow tasks, Spark jobs, datasets and dbt models in one graph.<br><br>
      <img src="assets/screenshots/map.png" alt="Unified lineage map across Airflow, Spark and dbt">
    </td>
  </tr>
  <tr>
    <td valign="top">
      <b>Integrations</b><br>
      Connection, last sync and entity counts, with manual sync.<br><br>
      <img src="assets/screenshots/integrations.png" alt="Integration cards for Airflow, Spark and dbt Core">
    </td>
    <td valign="top">
      <b>Executions</b><br>
      Airflow DAG runs and Spark jobs with status, duration and datasets.<br><br>
      <img src="assets/screenshots/executions.png" alt="Table of pipeline executions">
    </td>
  </tr>
</table>

Rebuild them with the app running:
`uv run --with playwright python assets/src/screenshots.py demo`.

## Local setup

Python 3.13 with [uv](https://docs.astral.sh/uv/), and Docker with Compose.

```bash
uv sync --all-groups
cp .env.example .env
docker compose up -d --build
```

This starts Neo4j, PostgreSQL, the Airflow webserver and scheduler, a Spark
master and worker, and the Konan backend.

| Service | URL |
|---|---|
| Konan UI and API | http://localhost:8000 |
| Neo4j Browser | http://localhost:7474 (Bolt on 7687) |
| Airflow | http://localhost:8080 (`admin` / `admin` from `.env.example`) |
| Spark master UI | http://localhost:8081 (RPC on 7077) |

To run only Neo4j in Docker and Konan on the host:
`docker compose up -d neo4j`, then `uv run uvicorn api.app:app --reload`.

<details>
<summary>Run the demo end to end</summary>

Build the demo dbt project (`jaffle_shop` on DuckDB) and load it:

```bash
git clone --depth 1 https://github.com/dbt-labs/jaffle_shop_duckdb.git data/jaffle_shop
cp examples/jaffle_shop/models/* data/jaffle_shop/models/
(cd data/jaffle_shop && uv run --project ../.. dbt build --profiles-dir . \
                     && uv run --project ../.. dbt docs generate --profiles-dir .)
uv run python -m ingestion.load --target data/jaffle_shop/target --reset --preserve-integrations
```

`--preserve-integrations` keeps the Airflow and Spark nodes already in the
graph. `konan_extras.yml` adds two dashboards and three metrics, since
jaffle_shop declares none.

Run the pipeline:

```bash
docker compose exec airflow-scheduler airflow dags unpause konan_ecommerce_pipeline
docker compose exec airflow-scheduler airflow dags trigger konan_ecommerce_pipeline
```

Its last task, `sync_konan_metadata`, syncs Airflow and Spark into Konan. You
can also sync from **Integrations** in the UI, or with
`curl -X POST localhost:8000/api/integrations/airflow/sync`.

Optionally, add AI descriptions, PII flags and vectors (needs Azure OpenAI):

```bash
uv run python -m enrichment.run
```

Results are cached, so a rerun on an unchanged project is fast and free.

</details>

## Configuration

All settings are in [`.env.example`](.env.example). The ones you are most
likely to change:

| Variable | Purpose |
|---|---|
| `NEO4J_URI`, `NEO4J_USER`, `NEO4J_PASSWORD` | The graph database |
| `AIRFLOW_BASE_URL`, `AIRFLOW_USERNAME`, `AIRFLOW_PASSWORD` | Airflow REST API |
| `SPARK_MASTER_UI_URL`, `SPARK_HISTORY_URL` | Spark REST API |
| `AZURE_OPENAI_*` | Copilot and enrichment. Optional. |
| `DUCKDB_PATH` | Warehouse for `run_sql`. Without it, `run_sql` is off. |
| `KONAN_API_KEY` | Protects the routes that write or cost money. Optional. |

**Never commit `.env`.**

## Verification

```bash
uv run pytest -q -rs
uvx ruff check .
```

Code tests need no Neo4j and no API keys. Tests that check facts about the
demo graph skip, with a reason, when it is not loaded or not enriched. CI
builds the demo dbt project, lints and runs the tests on every push to `main`
and every pull request.

## Layout

| Path | Contents |
|---|---|
| [`integrations/`](integrations/) | Airflow and Spark clients, parsers and importers, OpenLineage normalizer |
| [`ingestion/`](ingestion/) | dbt manifest reader, SQLGlot column lineage, dataset identity, Neo4j writers |
| [`enrichment/`](enrichment/) | AI descriptions, PII classification, embeddings |
| [`graphrag/`](graphrag/) | Retrieval and answers for the copilot |
| [`mcp_server/`](mcp_server/) | MCP tools and the SQL guard |
| [`api/`](api/) | FastAPI app, project import, integration routes, API key |
| [`ui/`](ui/) | Web UI in plain HTML, CSS and JavaScript |
| [`evaluation/`](evaluation/) | Questions, the three systems, metrics, past results |
| [`demo/`](demo/) | Airflow DAG, Spark job and sample data for the demo |
| [`examples/`](examples/) | Extra dbt files for jaffle_shop |
| [`docker/`](docker/) | Airflow image with the OpenLineage and Spark providers |
| [`tests/`](tests/) | Unit and graph tests |
| [`assets/`](assets/) | Logo, scenario, screenshots and the scripts that make them |

## Built with

Python 3.13, FastAPI, Neo4j 5 with APOC, SQLGlot, dbt Core with DuckDB,
Apache Airflow 2.10, Apache Spark 3.5, OpenLineage, Azure OpenAI, Ragas,
MLflow, the MCP Python SDK, Docker Compose and GitHub Actions.

## Limits

- Spark lineage is per dataset, not per column. OpenLineage Spark events do
  not carry column transformations reliably, and Konan does not guess them.
  Column lineage is exact for dbt only.
- A dataset whose schema cannot be confirmed stays unresolved rather than
  being merged on its name. Some real links appear only after the matching
  dbt project is imported.
- The copilot and enrichment need Azure OpenAI. Ingestion, the map, sync and
  the deterministic MCP tools work without it.
- `run_sql` supports DuckDB only.
- PII detection is done by a model, so it can miss columns. Until it has run,
  `run_sql` returns counts only.
- The API key is a single shared secret. There are no user accounts or roles.
- The Compose stack is for local use. It has default passwords and no TLS.

## License

[MIT](LICENSE).
