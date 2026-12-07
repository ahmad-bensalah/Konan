"""Tests for canonical dataset identity normalization and safe cross-platform matching."""

from ingestion.dataset_identity import (
    TableCandidate,
    dbt_table_identity,
    match_dataset_to_table,
    normalize_dataset_identity,
)


def test_normalize_jdbc_and_warehouse_uris():
    a = normalize_dataset_identity("jdbc:postgresql://localhost:5432/analytics", "raw.orders")
    b = normalize_dataset_identity("postgres://127.0.0.1:5432/analytics", "raw.orders")
    assert a.canonical_id == b.canonical_id
    assert a.database == "analytics"
    assert a.schema == "raw"
    assert a.name == "orders"


def test_different_schemas_never_share_canonical_id():
    raw_orders = normalize_dataset_identity("duckdb://local/jaffle_shop", "raw.orders")
    mart_orders = normalize_dataset_identity("duckdb://local/jaffle_shop", "analytics.orders")
    assert raw_orders.canonical_id != mart_orders.canonical_id
    assert raw_orders.schema == "raw"
    assert mart_orders.schema == "analytics"


def test_same_table_name_in_different_schemas_never_merges_accidentally():
    candidates = [
        TableCandidate(id="source.p.raw.orders", name="raw__orders", relation="orders", database="jaffle", schema="raw"),
        TableCandidate(id="model.p.orders", name="orders", relation="orders", database="jaffle", schema="analytics"),
    ]
    # Dataset explicitly in `analytics.orders` matches only analytics
    ds_analytics = normalize_dataset_identity("duckdb://local/jaffle", "analytics.orders")
    matched, reason = match_dataset_to_table(ds_analytics, candidates)
    assert matched is not None and matched.id == "model.p.orders"
    assert reason in {"database_schema_name", "schema_name"}

    # Dataset in a third schema `staging.orders` must NOT merge with raw or analytics
    ds_staging = normalize_dataset_identity("duckdb://local/jaffle", "staging.orders")
    matched_none, reason_none = match_dataset_to_table(ds_staging, candidates)
    assert matched_none is None
    assert reason_none == "unresolved"


def test_bare_table_name_alone_remains_unresolved():
    candidates = [
        TableCandidate(id="model.p.orders", name="orders", relation="orders", database="jaffle", schema="main"),
    ]
    bare = normalize_dataset_identity("spark://cluster", "orders")
    matched, reason = match_dataset_to_table(bare, candidates)
    assert matched is None
    assert reason == "unresolved"


def test_dbt_table_identity_matches_openlineage_duckdb_dataset():
    dbt_id = dbt_table_identity(database="jaffle_shop", schema="main", relation="raw_orders", adapter="duckdb")
    cand = TableCandidate(
        id="seed.jaffle_shop.raw_orders",
        name="raw_orders",
        relation="raw_orders",
        database=dbt_id.database,
        schema=dbt_id.schema,
        platform=dbt_id.platform,
        namespace=dbt_id.namespace,
        canonical_id=dbt_id.canonical_id,
    )
    ol_ds = normalize_dataset_identity("duckdb://local/jaffle_shop", "main.raw_orders")
    matched, reason = match_dataset_to_table(ol_ds, [cand])
    assert matched is not None and matched.id == "seed.jaffle_shop.raw_orders"
    assert reason in {"canonical_id", "database_schema_name"}


def test_conflicting_databases_never_merge():
    cand = TableCandidate(
        id="model.p.orders",
        name="orders",
        relation="orders",
        database="prod_db",
        schema="main",
    )
    dev_ds = normalize_dataset_identity("duckdb://local/dev_db", "main.orders")
    matched, _ = match_dataset_to_table(dev_ds, [cand])
    assert matched is None
