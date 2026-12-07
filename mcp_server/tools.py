"""Logique des outils Konan : fonctions Python normales, testables sans MCP.

`server.py` ne fait que les exposer en MCP. Règles communes :
- lecture seule, réponses déterministes (sauf `search_tables`, qui utilise des embeddings) ;
- sorties compactes et structurées (un LLM les lit : pas de gros dump) ;
- erreurs utiles : nom inconnu → suggestions « vouliez-vous dire… ».
"""

from __future__ import annotations

import difflib
import os
from functools import lru_cache
from pathlib import Path

from dotenv import load_dotenv
from neo4j import Driver

from enrichment.llm import LLM
from graphrag.retriever import _column_kpis, _name_hits, _rerank_with_neighbors, _vector_hits
from ingestion.neo4j_writer import get_driver
from ingestion.unified_graph import traverse_cross_platform
from mcp_server.sql_guard import run_safe_sql

MAX_DEPTH = 10


class ToolError(ValueError):
    """Erreur renvoyée telle quelle à l'IA : le message doit l'aider à se corriger."""


@lru_cache(maxsize=1)
def driver() -> Driver:
    d = get_driver()
    d.verify_connectivity()
    return d


@lru_cache(maxsize=1)
def llm() -> LLM:
    return LLM()


# ---------------------------------------------------------------------------
# Résolution d'un nom (« stg_orders », « stg_orders.order_id », « order_id »)
# ---------------------------------------------------------------------------
def resolve(name: str) -> dict:
    """Trouve l'entité désignée (Table, Column, Metric, Pipeline, Task, SparkApplication, SparkJob, Dataset).
    Lève ToolError avec des suggestions sinon."""
    key = name.strip().strip("`\"'").lower()
    records = (
        driver()
        .execute_query(
            """MATCH (n) WHERE (n:Table AND toLower(n.name) = $k)
                        OR (n:Column AND toLower(n.table + '.' + n.name) = $k)
                        OR (n:Metric AND (toLower(n.name) = $k OR toLower(n.label) = $k))
                        OR (n:Pipeline AND (toLower(n.dag_id) = $k OR toLower(n.name) = $k))
                        OR (n:Task AND toLower(n.name) = $k)
                        OR (n:SparkApplication AND (toLower(n.name) = $k OR toLower(n.app_id) = $k))
                        OR (n:SparkJob AND toLower(n.name) = $k)
                        OR (n:Dataset AND (toLower(n.name) = $k OR toLower(coalesce(n.short_name, '')) = $k OR toLower(n.canonical_id) = $k))
           RETURN n.id AS id, labels(n)[0] AS label, coalesce(n.table + '.', '') + n.name AS name
           ORDER BY CASE labels(n)[0]
               WHEN 'Table' THEN 0 WHEN 'Column' THEN 1 WHEN 'Metric' THEN 2
               WHEN 'Pipeline' THEN 3 WHEN 'Task' THEN 4 WHEN 'SparkApplication' THEN 5
               WHEN 'SparkJob' THEN 6 ELSE 7 END""",
            k=key,
        )
        .records
    )
    if not records and "." not in key:  # nom de colonne seul : « customer_lifetime_value »
        records = (
            driver()
            .execute_query(
                """MATCH (n:Column) WHERE toLower(n.name) = $k
               RETURN n.id AS id, 'Column' AS label, n.table + '.' + n.name AS name""",
                k=key,
            )
            .records
        )
        if len(records) > 1:
            raise ToolError(
                f"« {name} » est ambigu : précise la table. Candidats : "
                + ", ".join(sorted(r["name"] for r in records))
            )
    if not records:
        all_names = [
            r["name"]
            for r in driver()
            .execute_query(
                """MATCH (n) WHERE n:Table OR n:Column OR n:Metric OR n:Pipeline OR n:Task
                                 OR n:SparkApplication OR n:SparkJob OR n:Dataset
               RETURN coalesce(n.table + '.', '') + n.name AS name"""
            )
            .records
        ]
        close = difflib.get_close_matches(key, all_names, n=3, cutoff=0.6)
        hint = f" Vouliez-vous dire : {', '.join(close)} ?" if close else ""
        raise ToolError(f"« {name} » n'existe pas dans le graphe.{hint}")
    return dict(records[0])


def _desc(n: dict) -> str:
    return n.get("description") or n.get("ai_description") or ""


# ---------------------------------------------------------------------------
# 1. search_tables
# ---------------------------------------------------------------------------
def search_tables(query: str, k: int = 5) -> dict:
    k = max(1, min(k, 20))
    [vector] = llm().embed([query])
    seeds = _name_hits(driver(), query) + _vector_hits(driver(), vector, k * 2)
    hits = _rerank_with_neighbors(driver(), vector, seeds, k)
    llm().save_cache()
    details = {
        r["id"]: r
        for r in driver()
        .execute_query(
            """MATCH (n) WHERE n.id IN $ids
           RETURN n.id AS id, n.description AS description, n.ai_description AS ai_description,
                  n.data_type AS data_type, n.pii AS pii""",
            ids=[h.id for h in hits],
        )
        .records
    }
    return {
        "query": query,
        "results": [
            {
                "name": h.name,
                "type": h.label.lower(),
                "score": h.score,
                "description": _desc(details[h.id]),
                **({"data_type": details[h.id]["data_type"]} if h.label == "Column" else {}),
                **({"pii": True} if details[h.id]["pii"] else {}),
            }
            for h in hits
        ],
    }


# ---------------------------------------------------------------------------
# 2. get_lineage
# ---------------------------------------------------------------------------
def _column_paths(col_id: str, upstream: bool) -> list[list[dict]]:
    pattern = (
        f"(far:Column)-[:FLOWS_TO*1..{MAX_DEPTH}]->(c:Column {{id: $id}}) WHERE NOT ()-[:FLOWS_TO]->(far)"
        if upstream
        else f"(c:Column {{id: $id}})-[:FLOWS_TO*1..{MAX_DEPTH}]->(far:Column) WHERE NOT (far)-[:FLOWS_TO]->()"
    )
    records = (
        driver()
        .execute_query(
            f"""MATCH p={pattern}
            RETURN [n IN nodes(p) | n.table + '.' + n.name] AS names,
                   [r IN relationships(p) | [r.type, r.expression]] AS steps""",
            id=col_id,
        )
        .records
    )
    paths = []
    for r in records:
        path = [{"column": r["names"][0]}]
        for name, (rtype, expr) in zip(r["names"][1:], r["steps"], strict=True):
            step = {"column": name, "transformation": rtype}
            if expr:
                step["expression"] = expr
            path.append(step)
        paths.append(path)
    return sorted(paths, key=lambda p: [s["column"] for s in p])


def _table_neighbors(table_id: str, upstream: bool) -> list[dict]:
    pattern = (
        f"(x)-[:FEEDS*1..{MAX_DEPTH}]->(t:Table {{id: $id}})"
        if upstream
        else f"(t:Table {{id: $id}})-[:FEEDS*1..{MAX_DEPTH}]->(x)"
    )
    records = (
        driver()
        .execute_query(
            f"""MATCH p={pattern}
            RETURN x.name AS name, labels(x)[0] AS type, x.kind AS kind, min(length(p)) AS distance
            ORDER BY distance, name""",
            id=table_id,
        )
        .records
    )
    return [
        {"name": r["name"], "type": r["type"].lower(), "kind": r["kind"], "distance": r["distance"]}
        for r in records
    ]


def get_lineage(name: str, direction: str = "upstream") -> dict:
    if direction not in {"upstream", "downstream", "both"}:
        raise ToolError("direction doit valoir 'upstream', 'downstream' ou 'both'.")
    node = resolve(name)
    if node["label"] == "Metric":
        return {"node": node["name"], "type": "metric", "direction": direction, **_metric_card(node["id"])}
    out: dict = {"node": node["name"], "type": node["label"].lower(), "direction": direction}
    if node["label"] == "Column":
        for d in ("upstream", "downstream"):
            if direction in (d, "both"):
                out[d + "_paths"] = _column_paths(node["id"], upstream=(d == "upstream"))
        return out

    trav = traverse_cross_platform(driver(), node["id"], direction=direction, max_depth=MAX_DEPTH)
    if node["label"] == "Table":
        for d in ("upstream", "downstream"):
            if direction in (d, "both"):
                out[d] = _table_neighbors(node["id"], upstream=(d == "upstream"))
        out["cross_platform"] = trav
        return out

    for d in ("upstream", "downstream"):
        if direction in (d, "both"):
            out[d] = trav[d]
    out["edges"] = trav["edges"]
    return out


# ---------------------------------------------------------------------------
# 3. impact_analysis
# ---------------------------------------------------------------------------
def impact_analysis(name: str) -> dict:
    node = resolve(name)
    if node["label"] == "Table":
        downstream = _table_neighbors(node["id"], upstream=False)
        models = [x for x in downstream if x["type"] == "table"]
        dashboards = [x for x in downstream if x["type"] == "dashboard"]
        metrics = [x["name"] for x in downstream if x["type"] == "metric"]
        cross = traverse_cross_platform(driver(), node["id"], direction="downstream", max_depth=MAX_DEPTH)
        cross_consumers = [
            x for x in cross["downstream"]
            if x["type"] in {"pipeline", "task", "sparkapplication", "sparkjob", "dataset"}
        ]
        pii = (
            driver()
            .execute_query(
                """MATCH (t:Table)-[:HAS_COLUMN]->(c:Column {pii: true}) WHERE t.name IN $names
               RETURN c.table + '.' + c.name AS col ORDER BY col""",
                names=[m["name"] for m in models],
            )
            .records
        )
        out = {
            "node": node["name"],
            "type": "table",
            "summary": (
                f"Supprimer ou modifier {node['name']} casse {len(models)} modèle(s)"
                f", {len(dashboards)} dashboard(s) et {len(metrics)} métrique(s)"
                + (f", ainsi que {len(cross_consumers)} actif(s) Airflow/Spark." if cross_consumers else ".")
            ),
            "broken_models": models,
            "broken_dashboards": dashboards,
            "broken_metrics": metrics,
            "pii_columns_in_impacted_models": [r["col"] for r in pii],
        }
        if cross_consumers:
            out["impacted_platform_assets"] = cross_consumers
        return out

    if node["label"] in {"Pipeline", "Task", "SparkApplication", "SparkJob", "Dataset"}:
        cross = traverse_cross_platform(driver(), node["id"], direction="downstream", max_depth=MAX_DEPTH)
        items = cross["downstream"]
        tables = [x for x in items if x["type"] == "table"]
        datasets = [x for x in items if x["type"] == "dataset"]
        dashboards = [x for x in items if x["type"] == "dashboard"]
        metrics = [x["name"] for x in items if x["type"] == "metric"]
        jobs = [x for x in items if x["type"] in {"task", "sparkjob", "sparkapplication", "pipeline"}]
        return {
            "node": node["name"],
            "type": node["label"].lower(),
            "summary": (
                f"Un changement ou échec sur {node['name']} touche {len(tables)} table(s) dbt, "
                f"{len(datasets)} dataset(s), {len(jobs)} tâche(s)/job(s) et {len(dashboards)} dashboard(s)."
            ),
            "broken_models": tables,
            "broken_dashboards": dashboards,
            "broken_metrics": metrics,
            "impacted_datasets": datasets,
            "impacted_platform_assets": jobs,
            "edges": cross["edges"],
        }

    if node["label"] == "Metric":
        card = _metric_card(node["id"])
        return {
            "node": node["name"],
            "type": "metric",
            "summary": f"Modifier {node['name']} change {len(card['used_by_metrics'])} autre(s) métrique(s).",
            "broken_metrics": card["used_by_metrics"],
        }

    rec = (
        driver()
        .execute_query(
            f"""
        MATCH (c:Column {{id: $id}})
        OPTIONAL MATCH (c)-[:FLOWS_TO*1..{MAX_DEPTH}]->(d:Column)
        WITH c, collect(DISTINCT d) AS desc
        CALL (c, desc) {{
            UNWIND desc + [c] AS x
            OPTIONAL MATCH (x)-[u:JOINS_ON|FILTERS]->(m:Table)
            RETURN collect(DISTINCT CASE WHEN m IS NULL THEN null ELSE
                   {{model: m.name, usage: toLower(type(u)), via: x.table + '.' + x.name}} END) AS usages
        }}
        CALL (c, desc) {{
            UNWIND desc + [c] AS x
            OPTIONAL MATCH (x)-[:TESTED_BY]->(t:Test)
            RETURN collect(DISTINCT t.name) AS tests
        }}
        OPTIONAL MATCH (fk:Column)-[:REFERENCES]->(c)
        RETURN [d IN desc | {{column: d.table + '.' + d.name, pii: coalesce(d.pii, false)}}] AS columns,
               usages, tests, collect(DISTINCT fk.table + '.' + fk.name) AS foreign_keys
        """,
            id=node["id"],
        )
        .records[0]
    )

    columns = sorted(rec["columns"], key=lambda x: x["column"])
    usages = sorted(rec["usages"], key=lambda x: (x["model"], x["via"]))
    kpi = _column_kpis(driver(), node["id"])
    models = sorted({c["column"].split(".")[0] for c in columns} | {u["model"] for u in usages})
    return {
        "node": node["name"],
        "type": "column",
        "summary": (
            f"Supprimer {node['name']} touche {len(columns)} colonne(s) en aval et casse "
            f"{len(models)} modèle(s) : {', '.join(models) or 'aucun'}."
        ),
        "broken_models": models,
        "downstream_columns": columns,
        "used_in_joins_or_filters": usages,
        "failing_tests": sorted(rec["tests"]),
        "foreign_keys_pointing_here": sorted(rec["foreign_keys"]),
        "broken_metrics": sorted(m.split(" = ")[0] for m in kpi["metrics"]),
        "broken_dashboards": sorted(kpi["dashboards"]),
    }


# ---------------------------------------------------------------------------
# 4. explain_column (accepte aussi une table)
# ---------------------------------------------------------------------------
def _metric_card(metric_id: str) -> dict:
    """Formule d'une métrique, ce qu'elle lit (tables, colonnes, autres métriques) et qui l'utilise."""
    rec = (
        driver()
        .execute_query(
            f"""MATCH (m:Metric {{id: $id}})
            OPTIONAL MATCH (src)-[:FEEDS*1..{MAX_DEPTH}]->(m)
            WITH m, collect(DISTINCT CASE WHEN src:Table THEN src.name END) AS tables,
                    collect(DISTINCT CASE WHEN src:Metric THEN src.name + ' = ' + src.formula END) AS inputs
            OPTIONAL MATCH (m)<-[:FEEDS*0..{MAX_DEPTH}]-(:Metric)<-[:COMPUTES]-(c:Column)
            WITH m, tables, inputs, collect(DISTINCT c.table + '.' + c.name) AS columns
            OPTIONAL MATCH (m)-[:FEEDS*1..{MAX_DEPTH}]->(user:Metric)
            RETURN m, tables, inputs, columns, collect(DISTINCT user.name) AS users""",
            id=metric_id,
        )
        .records[0]
    )
    m = rec["m"]
    return {
        "label": m.get("label"),
        "metric_type": m.get("type"),
        "formula": m.get("formula"),
        "description": m.get("description") or None,
        "built_from_metrics": sorted(rec["inputs"]) or None,
        "tables": sorted(rec["tables"]),
        "columns": sorted(rec["columns"]),
        "used_by_metrics": sorted(rec["users"]),
    }


def explain_column(name: str) -> dict:
    node = resolve(name)
    if node["label"] == "Metric":
        return {"node": node["name"], "type": "metric", **_metric_card(node["id"])}
    if node["label"] in {"Pipeline", "Task", "SparkApplication", "SparkJob", "Dataset"}:
        rec = driver().execute_query("MATCH (n {id: $id}) RETURN n", id=node["id"]).records[0]
        props = dict(rec["n"])
        trav = traverse_cross_platform(driver(), node["id"], direction="both", max_depth=4)
        return {
            "node": node["name"],
            "type": node["label"].lower(),
            "platform": props.get("platform", node["label"].lower()),
            "description": props.get("description") or None,
            "properties": {
                k: v for k, v in props.items()
                if k not in {"id", "name", "description", "platform", "embedding", "embedding_text"} and v not in (None, "", [])
            },
            "upstream": trav["upstream"],
            "downstream": trav["downstream"],
        }
    if node["label"] == "Table":
        rec = (
            driver()
            .execute_query(
                """MATCH (t:Table {id: $id}) OPTIONAL MATCH (t)-[:HAS_COLUMN]->(c:Column)
               WITH t, c ORDER BY c.name
               RETURN t, collect({name: c.name, data_type: c.data_type,
                                  description: coalesce(c.description, c.ai_description),
                                  primary_key: c.is_primary_key, pii: c.pii}) AS columns""",
                id=node["id"],
            )
            .records[0]
        )
        t = rec["t"]
        return {
            "node": t["name"],
            "type": "table",
            "kind": t["kind"],
            "materialized": t.get("materialized"),
            "description": t.get("description") or None,
            "ai_description": t.get("ai_description"),
            "tags": t.get("tags"),
            "grain": t.get("grain") or None,  # une ligne = une valeur de ces colonnes
            "columns": rec["columns"],
        }

    rec = (
        driver()
        .execute_query(
            """MATCH (t:Table)-[:HAS_COLUMN]->(c:Column {id: $id})
           OPTIONAL MATCH (c)-[:TESTED_BY]->(x:Test)
           OPTIONAL MATCH (c)-[:REFERENCES]->(pk:Column)
           OPTIONAL MATCH (fk:Column)-[:REFERENCES]->(c)
           RETURN c, t.name AS table, collect(DISTINCT x.test_type + CASE WHEN coalesce(x.detail, '') = '' THEN '' ELSE ' (' + x.detail + ')' END) AS tests,
                  collect(DISTINCT pk.table + '.' + pk.name) AS references,
                  collect(DISTINCT fk.table + '.' + fk.name) AS referenced_by""",
            id=node["id"],
        )
        .records[0]
    )
    c = rec["c"]
    out = {
        "node": node["name"],
        "type": "column",
        "table": rec["table"],
        "data_type": c.get("data_type"),
        "description": c.get("description") or None,
        "ai_description": c.get("ai_description"),
        "tags": c.get("tags"),
        "pii": bool(c.get("pii")),
        "primary_key": bool(c.get("is_primary_key")),
        "foreign_key_to": rec["references"] or None,
        "referenced_by": rec["referenced_by"] or None,
        "tests": sorted(rec["tests"]) or None,
        "origin_paths": _column_paths(node["id"], upstream=True) or "colonne source",
    }
    if c.get("pii"):
        out["pii_category"] = c.get("pii_category")
    if c.get("in_warehouse") is False:
        out["warning"] = "Documentée dans dbt mais absente de la base : documentation obsolète."
    return {k: v for k, v in out.items() if v is not None}


# ---------------------------------------------------------------------------
# 5. find_pii
# ---------------------------------------------------------------------------
def find_pii(table: str | None = None) -> dict:
    table_name = None
    if table:
        node = resolve(table)
        if node["label"] != "Table":
            raise ToolError(f"« {table} » est une colonne : donne un nom de table.")
        table_name = node["name"]
    records = (
        driver()
        .execute_query(
            """MATCH (c:Column {pii: true}) WHERE $t IS NULL OR c.table = $t
           OPTIONAL MATCH (c)-[:FLOWS_TO]->(d:Column)
           RETURN c.table AS table, c.name AS column, c.pii_category AS category,
                  c.description IS NOT NULL AND c.description CONTAINS 'PII' AS documented_as_pii,
                  collect(d.table + '.' + d.name) AS flows_to
           ORDER BY table, column""",
            t=table_name,
        )
        .records
    )
    # Copies directes d'une colonne PII que l'IA n'a pas marquées : à vérifier par un humain
    suspects = (
        driver()
        .execute_query(
            f"""MATCH p=(s:Column {{pii: true}})-[:FLOWS_TO*1..{MAX_DEPTH}]->(c:Column)
            WHERE coalesce(c.pii, false) = false
              AND all(r IN relationships(p) WHERE r.type IN ['direct', 'renamed'])
              AND ($t IS NULL OR c.table = $t)
            RETURN DISTINCT c.table + '.' + c.name AS column, s.table + '.' + s.name AS copied_from""",
            t=table_name,
        )
        .records
    )
    found = [dict(r) for r in records]
    return {
        "scope": table_name or "toutes les tables",
        "summary": (
            f"{len(found)} colonne(s) PII dans {len({r['table'] for r in found})} table(s) ; "
            f"{sum(not r['documented_as_pii'] for r in found)} non documentée(s) comme PII."
        ),
        "pii_columns": found,
        "suspected_pii_by_lineage": [dict(r) for r in suspects],
        "note": "Seuls les noms de colonnes sont renvoyés, jamais les valeurs.",
    }


# ---------------------------------------------------------------------------
# 6. run_sql
# ---------------------------------------------------------------------------
def _pii_classification() -> tuple[set[tuple[str, str]], set[tuple[str, str]]]:
    """(colonnes PII, colonnes vérifiées non-PII) d'après le graphe.

    Une colonne dont `pii` n'a jamais été renseigné (pas d'enrichissement) n'est dans AUCUN
    des deux ensembles : run_sql la traite alors comme PII (échec fermé).
    """
    pii: set[tuple[str, str]] = set()
    reviewed: set[tuple[str, str]] = set()
    records = driver().execute_query(
        # nom PHYSIQUE de la table : c'est lui qu'on trouve dans le SQL envoyé à l'entrepôt
        "MATCH (t:Table)-[:HAS_COLUMN]->(c:Column) WHERE c.pii IS NOT NULL "
        "RETURN coalesce(t.relation, t.name) AS t, c.name AS c, c.pii AS pii"
    ).records
    for r in records:
        key = (r["t"].lower(), r["c"].lower())
        (pii if r["pii"] else reviewed).add(key)
    return pii, reviewed


def run_sql(query: str, limit: int = 100) -> dict:
    load_dotenv()
    if not os.environ.get("DUCKDB_PATH"):
        raise ToolError(
            "run_sql n'est pas configuré : mettre DUCKDB_PATH=/chemin/entrepot.duckdb dans .env "
            "(seul DuckDB est pris en charge pour l'instant)."
        )
    db_path = Path(os.environ["DUCKDB_PATH"])
    pii, reviewed = _pii_classification()
    return run_safe_sql(query, db_path=db_path, pii_columns=pii, limit=limit, reviewed_columns=reviewed)


# ---------------------------------------------------------------------------
# 7. Cross-platform tools (Airflow, Spark, Runs, Unified Lineage)
# ---------------------------------------------------------------------------
def search_pipelines(query: str, platform: str | None = None, limit: int = 15) -> dict:
    """Search Airflow DAGs, tasks, Spark applications/jobs, and external datasets (read-only)."""
    limit = max(1, min(int(limit), 50))
    q = query.strip().lower()
    records = (
        driver()
        .execute_query(
            """
            MATCH (n)
            WHERE (n:Pipeline OR n:Task OR n:SparkApplication OR n:SparkJob OR n:Dataset)
              AND ($platform IS NULL OR toLower(coalesce(n.platform, '')) = toLower($platform))
              AND ($q = '' OR toLower(coalesce(n.name, '')) CONTAINS $q
                   OR toLower(coalesce(n.description, '')) CONTAINS $q
                   OR toLower(coalesce(n.dag_id, '')) CONTAINS $q
                   OR toLower(coalesce(n.operator, '')) CONTAINS $q
                   OR toLower(coalesce(n.canonical_id, '')) CONTAINS $q)
            RETURN n.id AS id, labels(n)[0] AS type, n.name AS name,
                   coalesce(n.platform, toLower(labels(n)[0])) AS platform,
                   n.status AS status, n.description AS description
            ORDER BY type, name
            LIMIT $limit
            """,
            q=q,
            platform=platform,
            limit=limit,
        )
        .records
    )
    return {"query": query, "platform": platform, "results": [dict(r) for r in records]}


def get_airflow_dag(dag_id: str) -> dict:
    """Inspect an Airflow DAG: tasks, control-flow dependencies, datasets, and recent runs."""
    rec = (
        driver()
        .execute_query(
            """
            MATCH (p:Pipeline)
            WHERE toLower(p.dag_id) = toLower($d) OR toLower(p.name) = toLower($d)
            RETURN p
            """,
            d=dag_id.strip(),
        )
        .records
    )
    if not rec:
        raise ToolError(f"Airflow DAG '{dag_id}' not found in the lineage graph.")
    p = dict(rec[0]["p"])
    pid = p["id"]

    tasks = [
        dict(r)
        for r in driver()
        .execute_query(
            """
            MATCH (p:Pipeline {id: $pid})-[:CONTAINS_TASK]->(t:Task)
            OPTIONAL MATCH (t)-[:DEPENDS_ON_TASK]->(down:Task)
            OPTIONAL MATCH (t)-[:READS]->(in_ds)
            OPTIONAL MATCH (t)-[:WRITES]->(out_ds)
            OPTIONAL MATCH (t)-[:EXECUTES]->(sp)
            RETURN t.task_id AS task_id, t.operator AS operator, t.description AS description,
                   collect(DISTINCT down.task_id) AS downstream_tasks,
                   collect(DISTINCT in_ds.name) AS reads,
                   collect(DISTINCT out_ds.name) AS writes,
                   collect(DISTINCT sp.name) AS executes_spark
            ORDER BY task_id
            """,
            pid=pid,
        )
        .records
    ]
    runs = [
        dict(r)
        for r in driver()
        .execute_query(
            """
            MATCH (p:Pipeline {id: $pid})-[:HAS_RUN]->(r:PipelineRun)
            RETURN r.run_id AS run_id, r.status AS status, r.execution_date AS execution_date,
                   r.start_time AS start_time, r.end_time AS end_time,
                   r.duration_ms AS duration_ms, r.error_message AS error_message
            ORDER BY coalesce(r.start_time, r.execution_date) DESC
            LIMIT 20
            """,
            pid=pid,
        )
        .records
    ]
    return {
        "dag_id": p.get("dag_id") or p.get("name"),
        "description": p.get("description"),
        "schedule": p.get("schedule"),
        "owners": p.get("owners") or [],
        "tags": p.get("tags") or [],
        "is_paused": p.get("is_paused"),
        "tasks": tasks,
        "runs": runs,
    }


def get_spark_application(name_or_id: str) -> dict:
    """Inspect a Spark application, its Spark jobs, upstream Airflow task, and datasets."""
    rec = (
        driver()
        .execute_query(
            """
            MATCH (a:SparkApplication)
            WHERE toLower(a.app_id) = toLower($k) OR toLower(a.name) = toLower($k) OR toLower(a.id) = toLower($k)
            RETURN a
            """,
            k=name_or_id.strip(),
        )
        .records
    )
    if not rec:
        raise ToolError(f"Spark application '{name_or_id}' not found in the lineage graph.")
    a = dict(rec[0]["a"])
    aid = a["id"]
    jobs = [
        dict(r)
        for r in driver()
        .execute_query(
            """
            MATCH (a:SparkApplication {id: $aid})-[:CONTAINS_JOB]->(j:SparkJob)
            OPTIONAL MATCH (j)-[:READS]->(in_ds)
            OPTIONAL MATCH (j)-[:WRITES]->(out_ds)
            OPTIONAL MATCH (t:Task)-[:EXECUTES]->(j)
            RETURN j.job_id AS job_id, j.name AS name, j.status AS status,
                   j.start_time AS start_time, j.end_time AS end_time, j.duration_ms AS duration_ms,
                   j.error_message AS error_message,
                   collect(DISTINCT in_ds.name) AS inputs,
                   collect(DISTINCT out_ds.name) AS outputs,
                   collect(DISTINCT t.name) AS triggered_by_tasks
            ORDER BY start_time DESC, name
            """,
            aid=aid,
        )
        .records
    ]
    return {
        "app_id": a.get("app_id"),
        "name": a.get("name"),
        "status": a.get("status"),
        "master": a.get("master"),
        "start_time": a.get("start_time"),
        "end_time": a.get("end_time"),
        "duration_ms": a.get("duration_ms"),
        "jobs": jobs,
    }


def get_pipeline_runs(
    platform: str | None = None,
    status: str | None = None,
    limit: int = 25,
) -> dict:
    """Retrieve recent Airflow DAG runs and Spark execution records (read-only)."""
    limit = max(1, min(int(limit), 100))
    runs: list[dict] = []

    if platform in (None, "", "airflow"):
        rows = (
            driver()
            .execute_query(
                """
                MATCH (p:Pipeline)-[:HAS_RUN]->(r:PipelineRun)
                WHERE $status IS NULL OR toLower(r.status) = toLower($status)
                OPTIONAL MATCH (p)-[:PRODUCES]->(ds)
                RETURN 'airflow' AS platform, p.dag_id AS pipeline, r.run_id AS run_id,
                       r.status AS status, coalesce(r.start_time, r.execution_date) AS start_time, r.end_time AS end_time,
                       r.duration_ms AS duration_ms, r.error_message AS error_message,
                       collect(DISTINCT ds.name) AS datasets
                ORDER BY start_time DESC
                LIMIT $limit
                """,
                status=status,
                limit=limit,
            )
            .records
        )
        runs.extend(dict(r) for r in rows)

    if platform in (None, "", "spark"):
        rows = (
            driver()
            .execute_query(
                """
                MATCH (a:SparkApplication)-[:CONTAINS_JOB]->(j:SparkJob)
                WHERE $status IS NULL OR toLower(j.status) = toLower($status)
                OPTIONAL MATCH (j)-[:WRITES]->(out_ds)
                OPTIONAL MATCH (j)-[:READS]->(in_ds)
                RETURN 'spark' AS platform, a.name AS pipeline, j.name AS run_id,
                       j.status AS status, coalesce(j.start_time, '') AS start_time, j.end_time AS end_time,
                       j.duration_ms AS duration_ms, j.error_message AS error_message,
                       collect(DISTINCT in_ds.name) + collect(DISTINCT out_ds.name) AS datasets
                ORDER BY start_time DESC
                LIMIT $limit
                """,
                status=status,
                limit=limit,
            )
            .records
        )
        runs.extend(dict(r) for r in rows)

    runs.sort(key=lambda x: x.get("start_time") or "", reverse=True)
    return {"runs": runs[:limit], "total": len(runs[:limit])}


def get_cross_platform_lineage(name: str, direction: str = "both") -> dict:
    """Trace end-to-end lineage across Airflow, Spark, external Datasets, and dbt models."""
    if direction not in {"upstream", "downstream", "both"}:
        raise ToolError("direction must be 'upstream', 'downstream', or 'both'.")
    node = resolve(name)
    target_id = node["id"]
    if node["label"] == "Column":
        col_rec = (
            driver()
            .execute_query("MATCH (t:Table)-[:HAS_COLUMN]->(c:Column {id: $id}) RETURN t.id AS tid", id=target_id)
            .records
        )
        if col_rec:
            target_id = col_rec[0]["tid"]
    trav = traverse_cross_platform(driver(), target_id, direction=direction, max_depth=MAX_DEPTH)
    out = {
        "node": node["name"],
        "type": node["label"].lower(),
        "direction": direction,
        **trav,
    }
    if node["label"] == "Column":
        out["column_upstream_paths"] = _column_paths(node["id"], upstream=True)
        out["column_downstream_paths"] = _column_paths(node["id"], upstream=False)
    return out
