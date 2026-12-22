# Graph Report - Konan  (2026-12-22)

## Corpus Check
- 77 files · ~279,923 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 16 file(s) not represented in the graph (top: (none) 6, .jsonl 6, .example 1)

## Summary
- 930 nodes · 2207 edges · 51 communities (39 shown, 12 thin omitted)
- Extraction: 95% EXTRACTED · 5% INFERRED · 0% AMBIGUOUS · INFERRED: 100 edges (avg confidence: 0.9)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `1ac30eea`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- unified_graph.py
- column_lineage.py
- api/importer.py
- app.js
- pathlib
- server.py
- test_api.py
- app.py
- tools.py
- sync_airflow
- normalizer.py
- driver
- test_mcp.py
- spark/importer.py
- neo4j_writer.py
- test_ingestion.py
- evaluation/run.py
- run_safe_sql
- tools.py
- spark/parser.py
- describe.py
- sql_guard.py
- driver
- integrations_routes.py
- LLM
- outline_text.py
- IntegrationRegistry
- ragas_eval.py
- _diagram
- Évaluation 2026-11-28_182238
- Évaluation 2026-11-29_095337
- Évaluation 2026-11-29_100404
- README.md
- Évaluation 2026-11-28_175648
- ToolError
- _expected_error
- Évaluation 2026-11-28_180318
- Product
- neo4j_writer.py
- konan
- process_orders.py
- screenshots.py
- conftest.py
- llm.py
- Konan web UI

## God Nodes (most connected - your core abstractions)
1. `driver()` - 41 edges
2. `LLM` - 28 edges
3. `IntegrationRegistry` - 27 edges
4. `normalize_dataset_identity()` - 22 edges
5. `load_project()` - 22 edges
6. `sync_airflow()` - 22 edges
7. `normalize_event()` - 22 edges
8. `OpenLineageEventStore` - 22 edges
9. `sync_spark()` - 20 edges
10. `retrieve()` - 19 edges

## Surprising Connections (you probably didn't know these)
- `The graph` --references--> `Table`  [INFERRED]
  README.md → ingestion/manifest.py
- `The graph` --references--> `Column`  [INFERRED]
  README.md → ingestion/manifest.py
- `The graph` --references--> `Test`  [INFERRED]
  README.md → ingestion/manifest.py
- `The graph` --references--> `Dashboard`  [INFERRED]
  README.md → ingestion/manifest.py
- `The graph` --references--> `Metric`  [INFERRED]
  README.md → ingestion/manifest.py

## Import Cycles
- None detected.

## Communities (51 total, 12 thin omitted)

### Community 0 - "unified_graph.py"
Cohesion: 0.06
Nodes (44): _clean_ident(), DatasetIdentity, dbt_table_identity(), match_dataset_to_table(), _cand_names(), normalize_dataset_identity(), _normalize_namespace(), _split_dataset_name() (+36 more)

### Community 1 - "column_lineage.py"
Cohesion: 0.14
Nodes (13): lineage(), _build_schema(), _classify(), _col_name(), column_lineage(), ColumnFlow, ColumnUsage, _flows_for_model() (+5 more)

### Community 2 - "api/importer.py"
Cohesion: 0.08
Nodes (22): import_project(), load_project(), unload_project(), check_files(), ImportRefused, Job, _launch(), load_saved() (+14 more)

### Community 3 - "app.js"
Cohesion: 0.11
Nodes (48): addArtifactCard(), addFiles(), api(), applyLang(), applyTransform(), ask(), authHeaders(), canvasEl (+40 more)

### Community 4 - "pathlib"
Cohesion: 0.15
Nodes (3): _run_dbt_if_present(), _git_commit(), log_runs()

### Community 5 - "server.py"
Cohesion: 0.14
Nodes (12): _call(), explain_column(), find_pii(), get_airflow_dag(), get_cross_platform_lineage(), get_lineage(), get_pipeline_runs(), get_spark_application() (+4 more)

### Community 6 - "test_api.py"
Cohesion: 0.12
Nodes (6): _roles(), test_diagramme_impact_fr_et_en(), test_diagramme_origine_colonne_suit_le_vrai_chemin(), test_diagramme_pii(), test_nom_de_projet_sans_caracteres_dangereux(), test_overview_compte_les_pii()

### Community 7 - "app.py"
Cohesion: 0.12
Nodes (13): examples(), first(), graph(), health(), impact(), import_status(), index(), node() (+5 more)

### Community 8 - "tools.py"
Cohesion: 0.20
Nodes (10): answer(), _column_facts(), _column_kpis(), _copy_groups(), _execution_facts(), _fmt_step(), _platform_node_facts(), Retrieval (+2 more)

### Community 9 - "sync_airflow"
Cohesion: 0.16
Nodes (6): AirflowClient, AirflowClientError, AirflowConfig, get_airflow_status(), sync_airflow(), test_airflow_unreachable_is_isolated()

### Community 10 - "normalizer.py"
Cohesion: 0.09
Nodes (21): ingest_openlineage_events(), NormalizedDataset, NormalizedEvent, NormalizedJob, NormalizedRun, OpenLineageDataset, OpenLineageJob, OpenLineageRun (+13 more)

### Community 11 - "driver"
Cohesion: 0.28
Nodes (11): airflow_status(), get_airflow_dag_detail(), get_spark_application_detail(), list_airflow_dags(), list_airflow_runs(), list_executions(), list_spark_applications(), _q() (+3 more)

### Community 12 - "test_mcp.py"
Cohesion: 0.12
Nodes (10): _demo_warehouse(), _has_metrics(), test_explain_doc_obsolete(), test_impact_colonne_voit_les_jointures(), test_impact_jusquaux_kpi_et_dashboards(), test_impact_table(), test_lineage_avec_transformations(), test_lineage_renommage() (+2 more)

### Community 13 - "spark/importer.py"
Cohesion: 0.18
Nodes (6): SparkClient, SparkClientError, SparkConfig, get_spark_status(), sync_spark(), test_spark_unreachable_is_isolated()

### Community 14 - "neo4j_writer.py"
Cohesion: 0.21
Nodes (7): _column_text(), embed_all(), semantic_search(), _table_text(), main(), main(), get_driver()

### Community 15 - "test_ingestion.py"
Cohesion: 0.06
Nodes (36): _add_grain(), _add_keys(), _add_metrics(), Column, Dashboard, group_by_columns(), load_project(), Metric (+28 more)

### Community 16 - "evaluation/run.py"
Cohesion: 0.16
Nodes (10): ragas_scores(), load_questions(), main(), mean(), summarize(), cell(), _cosine(), HumanDocIndex (+2 more)

### Community 17 - "run_safe_sql"
Cohesion: 0.18
Nodes (11): _jsonable(), run_safe_sql(), SQLRefused, run(), test_colonne_non_verifiee_refusee(), test_colonne_verifiee_autorisee(), test_count_sur_pii_autorise(), test_graphe_vide_bloque_tout_sauf_count() (+3 more)

### Community 18 - "tools.py"
Cohesion: 0.17
Nodes (9): Hit, _name_hits(), _rerank_with_neighbors(), _vector_hits(), _desc(), get_pipeline_runs(), llm(), search_pipelines() (+1 more)

### Community 19 - "spark/parser.py"
Cohesion: 0.11
Nodes (17): SparkApplicationRecord, SparkDatasetEdge, SparkJobNode, SparkMetadataBundle, SparkSyncResult, _duration_ms(), _epoch_ms_to_iso(), merge_spark_openlineage() (+9 more)

### Community 20 - "describe.py"
Cohesion: 0.15
Nodes (8): describe_all(), ask(), _fetch_graph(), _indexes(), _lineage_layers(), _lineage_order(), visit(), _prompt()

### Community 21 - "sql_guard.py"
Cohesion: 0.15
Nodes (3): check_query(), _function_name(), _schema()

### Community 22 - "driver"
Cohesion: 0.22
Nodes (12): traverse_cross_platform(), bfs(), _column_paths(), driver(), explain_column(), get_cross_platform_lineage(), get_lineage(), impact_analysis() (+4 more)

### Community 23 - "integrations_routes.py"
Cohesion: 0.36
Nodes (3): configured_key(), require_api_key(), warn_if_open()

### Community 25 - "outline_text.py"
Cohesion: 0.13
Nodes (11): _fill(), outline(), _run_to_path(), mentions(), _recall(), score(), test_abstention_only_scored_for_out_of_graph(), test_case_insensitive() (+3 more)

### Community 27 - "IntegrationRegistry"
Cohesion: 0.32
Nodes (4): list_integrations(), IntegrationRegistry, IntegrationStatus, status_to_dict()

### Community 28 - "ragas_eval.py"
Cohesion: 0.07
Nodes (12): _build_metrics(), _score_all(), _score_row(), key(), test_bonne_cle_acceptee(), test_cle_absente_ou_fausse_refusee(), test_serveur_mcp(), _FakeDriver (+4 more)

### Community 29 - "_diagram"
Cohesion: 0.17
Nodes (8): ask(), AskRequest, _diagram(), _intent(), _reach(), find_pii(), test_enrichissement_complet(), test_find_pii()

### Community 30 - "Évaluation 2026-11-28_182238"
Cohesion: 0.25
Nodes (7): definition (7 questions), hors_graphe (3 questions), impact (8 questions), origine (8 questions), pii (4 questions), tous (30 questions), Évaluation 2026-11-28_182238

### Community 31 - "Évaluation 2026-11-29_095337"
Cohesion: 0.25
Nodes (7): definition (7 questions), hors_graphe (3 questions), impact (8 questions), origine (8 questions), pii (4 questions), tous (30 questions), Évaluation 2026-11-29_095337

### Community 32 - "Évaluation 2026-11-29_100404"
Cohesion: 0.25
Nodes (7): definition (7 questions), hors_graphe (3 questions), impact (8 questions), origine (8 questions), pii (4 questions), tous (30 questions), Évaluation 2026-11-29_100404

### Community 33 - "README.md"
Cohesion: 0.09
Nodes (20): definition (9 questions), hors_graphe (3 questions), impact (10 questions), origine (8 questions), pii (4 questions), tous (34 questions), Évaluation 2026-11-29_105929, A Monday morning (+12 more)

### Community 34 - "Évaluation 2026-11-28_175648"
Cohesion: 0.33
Nodes (5): hors_graphe (1 questions), impact (1 questions), origine (1 questions), tous (3 questions), Évaluation 2026-11-28_175648

### Community 35 - "ToolError"
Cohesion: 0.17
Nodes (7): get_airflow_dag(), get_spark_application(), _pii_classification(), run_sql(), ToolError, test_run_sql_sans_base_configuree(), test_run_sql_utilise_les_pii_du_graphe()

### Community 37 - "Évaluation 2026-11-28_180318"
Cohesion: 0.40
Nodes (4): impact (1 questions), origine (1 questions), tous (2 questions), Évaluation 2026-11-28_180318

### Community 38 - "Product"
Cohesion: 0.18
Nodes (10): Brand Commitments, Capabilities and Constraints, Evidence on Hand, Operating Context, Platform, Positioning, Product, Product Principles (+2 more)

### Community 39 - "neo4j_writer.py"
Cohesion: 0.29
Nodes (3): main(), count_graph(), write_project()

### Community 46 - "process_orders.py"
Cohesion: 0.36
Nodes (4): _build_event(), _emit_openlineage(), _now_iso(), run()

### Community 47 - "screenshots.py"
Cohesion: 0.36
Nodes (3): ask(), main(), shoot()

## Knowledge Gaps
- **1 isolated node(s):** `konan`
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 351 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **12 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `The graph` connect `test_ingestion.py` to `README.md`?**
  _High betweenness centrality (0.043) - this node is a cross-community bridge._
- **Are the 5 inferred relationships involving `driver()` (e.g. with `main()` and `main()`) actually correct?**
  _`driver()` has 5 INFERRED edges - model-reasoned connections that need verification._
- **What connects `konan` to the rest of the system?**
  _1 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `unified_graph.py` be split into smaller, more focused modules?**
  _Cohesion score 0.06050420168067227 - nodes in this community are weakly interconnected._
- **Why does `IntegrationRegistry` connect `IntegrationRegistry` to `unified_graph.py`, `api/importer.py`, `neo4j_writer.py`, `app.py`, `sync_airflow`, `normalizer.py`, `driver`, `spark/importer.py`, `spark/parser.py`, `registry.py`?**
  _High betweenness centrality (0.040) - this node is a cross-community bridge._
- **Are the 9 inferred relationships involving `LLM` (e.g. with `describe_all()` and `embed_all()`) actually correct?**
  _`LLM` has 9 INFERRED edges - model-reasoned connections that need verification._
- **Should `column_lineage.py` be split into smaller, more focused modules?**
  _Cohesion score 0.14333333333333334 - nodes in this community are weakly interconnected._