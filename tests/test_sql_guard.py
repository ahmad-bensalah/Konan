"""Sécurité de run_sql : n'a besoin que du fichier DuckDB (pas de Neo4j, pas de LLM)."""

from pathlib import Path

import pytest

from mcp_server.sql_guard import SQLRefused, run_safe_sql

DB = Path(__file__).resolve().parent.parent / "data/jaffle_shop/jaffle_shop.duckdb"
PII = {
    ("customers", "first_name"),
    ("customers", "last_name"),
    ("stg_customers", "first_name"),
    ("stg_customers", "last_name"),
    ("raw_customers", "first_name"),
    ("raw_customers", "last_name"),
}

pytestmark = pytest.mark.skipif(not DB.exists(), reason="lancer dbt build d'abord")


def run(sql, limit=100):
    return run_safe_sql(sql, db_path=DB, pii_columns=PII, limit=limit)


def test_select_ok():
    r = run("select status, count(*) as n from orders group by status")
    assert r["columns"] == ["status", "n"]
    assert r["row_count"] >= 1


def test_limit_impose_et_signale():
    r = run("select * from orders", limit=5)
    assert r["row_count"] == 5 and r["truncated"] is True
    assert "LIMIT 6" in r["executed_sql"]  # limit + 1 pour savoir si c'est tronqué


def test_count_sur_pii_autorise():
    assert run("select count(distinct first_name) from customers")["rows"][0][0] > 0


@pytest.mark.parametrize(
    "sql, motif",
    [
        ("select first_name from customers", "PII"),
        ("select * from customers", "PII"),  # étoile dépliée
        ("with x as (select last_name n from stg_customers) select n from x", "PII"),  # alias / CTE
        ("select upper(first_name) from raw_customers", "PII"),  # dans une fonction
        ("insert into orders values (1)", "lecture"),
        ("drop table orders", "lecture"),
        ("update orders set status = 'x'", "lecture"),
        ("select 1; drop table orders", "Une seule requête"),
        ("select * from read_csv('/etc/passwd')", "Fonction interdite"),
        ("select * from '/etc/passwd'", "Table inconnue"),
        ("select * from secrets", "Table inconnue"),
        ("pragma database_list", "lecture"),
        ("attach '/tmp/x.db' as x", "lecture"),
        ("select getenv('HOME')", "Fonction interdite"),
        ("select pas_une_colonne from orders", "introuvable"),
    ],
)
def test_requetes_refusees(sql, motif):
    with pytest.raises(SQLRefused, match=motif):
        run(sql)


# --- échec fermé : sans classification PII, une colonne non vérifiée est refusée -----------
def test_colonne_non_verifiee_refusee():
    reviewed = {("orders", "status")}
    with pytest.raises(SQLRefused, match="pas encore vérifiées"):
        run_safe_sql("select order_id from orders", db_path=DB, pii_columns=set(), reviewed_columns=reviewed)


def test_graphe_vide_bloque_tout_sauf_count():
    """Enrichissement pas lancé : aucune colonne classée, donc aucune valeur ne sort."""
    with pytest.raises(SQLRefused, match="PII"):
        run_safe_sql("select * from customers", db_path=DB, pii_columns=set(), reviewed_columns=set())
    r = run_safe_sql("select count(*) from customers", db_path=DB, pii_columns=set(), reviewed_columns=set())
    assert r["rows"][0][0] > 0


def test_colonne_verifiee_autorisee():
    reviewed = {("orders", "status")}
    r = run_safe_sql("select distinct status from orders", db_path=DB, pii_columns=set(), reviewed_columns=reviewed)
    assert r["row_count"] >= 1
