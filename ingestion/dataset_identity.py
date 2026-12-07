"""Canonical dataset identity normalization and safe cross-platform matching.

Every platform (dbt, Airflow, Spark) refers to datasets differently:
- dbt: `(database, schema, relation/alias, adapter_type)`
- OpenLineage / Spark / Airflow: `(namespace, name)` plus optional `dataSource` or `symlinks` facets.

This module normalizes dataset references into canonical identities and performs
strict matching so two tables with the same bare name in different schemas
(e.g. `raw.orders` vs `analytics.orders`) are never merged accidentally.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from urllib.parse import urlparse

_SCHEME_PLATFORM_MAP = {
    "duckdb": "duckdb",
    "postgres": "postgres",
    "postgresql": "postgres",
    "snowflake": "snowflake",
    "bigquery": "bigquery",
    "redshift": "redshift",
    "spark": "spark",
    "databricks": "databricks",
    "trino": "trino",
    "mysql": "mysql",
    "file": "filesystem",
    "s3": "s3",
    "s3a": "s3",
    "gs": "gcs",
    "abfs": "adls",
    "abfss": "adls",
    "hdfs": "hdfs",
    "jdbc": "jdbc",
}

_LOCAL_HOSTS = {"localhost", "127.0.0.1", "0.0.0.0", ""}


def _clean_ident(value: str | None) -> str:
    if not value:
        return ""
    return value.strip().strip('"`[]').lower()


def _normalize_namespace(namespace: str | None) -> tuple[str, str, str]:
    """Extract `(normalized_namespace, inferred_platform, inferred_db)` from an OpenLineage namespace."""
    raw = (namespace or "").strip()
    if not raw:
        return "default", "unknown", ""

    # Handle jdbc:postgresql://host:5432/db style
    if raw.startswith("jdbc:"):
        raw_inner = raw[5:]
        parsed = urlparse(raw_inner)
        platform = _SCHEME_PLATFORM_MAP.get(parsed.scheme.lower(), parsed.scheme.lower() or "jdbc")
        host = (parsed.hostname or "").lower()
        db = _clean_ident(parsed.path.lstrip("/").split("/")[0]) if parsed.path else ""
        host_part = "local" if host in _LOCAL_HOSTS else host
        norm_ns = f"{platform}://{host_part}" + (f"/{db}" if db else "")
        return norm_ns, platform, db

    if "://" in raw:
        parsed = urlparse(raw)
        scheme = parsed.scheme.lower()
        platform = _SCHEME_PLATFORM_MAP.get(scheme, scheme or "unknown")
        host = (parsed.hostname or "").lower()
        path = parsed.path.strip("/")
        if scheme in {"file", "local"}:
            norm_ns = f"file://{path}" if path else "file://local"
            return norm_ns, "filesystem", ""
        if scheme in {"s3", "s3a", "gs", "abfs", "abfss", "hdfs"}:
            bucket = host
            norm_ns = f"{platform}://{bucket}" + (f"/{path}" if path else "")
            return norm_ns, platform, ""
        host_part = "local" if host in _LOCAL_HOSTS else host
        first_seg = _clean_ident(path.split("/")[0]) if path else ""
        norm_ns = f"{platform}://{host_part}" + (f"/{path}" if path else "")
        return norm_ns, platform, first_seg

    # Plain identifier namespace like "duckdb", "jaffle_shop", "warehouse"
    cleaned = _clean_ident(raw)
    platform = _SCHEME_PLATFORM_MAP.get(cleaned, cleaned)
    return cleaned, platform, ""


def _split_dataset_name(name: str, namespace_platform: str) -> tuple[str, str, str]:
    """Parse a dataset name into `(database, schema, table_name)` without guessing."""
    raw = (name or "").strip()
    if not raw:
        return "", "", ""

    # Path-like dataset names (e.g. /opt/spark/data/staged_orders.parquet or data/warehouse/orders)
    if "/" in raw and not raw.startswith("`"):
        cleaned_path = raw.rstrip("/")
        # Strip common warehouse/file extensions on the leaf dataset only
        parts = [p for p in cleaned_path.split("/") if p]
        leaf = parts[-1] if parts else cleaned_path
        leaf_no_ext = re.sub(r"\.(parquet|csv|json|jsonl|orc|avro|delta|iceberg)$", "", leaf, flags=re.I)
        schema_hint = _clean_ident(parts[-2]) if len(parts) >= 2 else ""
        return "", schema_hint, _clean_ident(leaf_no_ext)

    parts = [_clean_ident(p) for p in raw.split(".") if _clean_ident(p)]
    if len(parts) >= 3:
        return parts[-3], parts[-2], parts[-1]
    if len(parts) == 2:
        return "", parts[0], parts[1]
    if len(parts) == 1:
        return "", "", parts[0]
    return "", "", ""


@dataclass(frozen=True)
class DatasetIdentity:
    """Canonical identity for any dataset or warehouse table across platforms."""

    canonical_id: str
    platform: str
    namespace: str
    database: str
    schema: str
    name: str
    environment: str = ""
    uri: str = ""

    @property
    def qualified_name(self) -> str:
        parts = [p for p in (self.database, self.schema, self.name) if p]
        return ".".join(parts)

    @property
    def schema_table(self) -> str:
        if self.schema and self.name:
            return f"{self.schema}.{self.name}"
        return ""


def normalize_dataset_identity(
    namespace: str | None,
    name: str,
    *,
    platform: str | None = None,
    database: str | None = None,
    schema: str | None = None,
    environment: str | None = None,
    uri: str | None = None,
) -> DatasetIdentity:
    """Normalize a dataset reference into a deterministic `DatasetIdentity`."""
    norm_ns, ns_platform, ns_db = _normalize_namespace(namespace)
    parsed_db, parsed_schema, parsed_name = _split_dataset_name(name, ns_platform)

    final_platform = _clean_ident(platform) or ns_platform or "unknown"
    final_db = _clean_ident(database) or parsed_db or ns_db
    final_schema = _clean_ident(schema) or parsed_schema
    final_name = parsed_name or _clean_ident(name)
    final_env = _clean_ident(environment)

    # Construct canonical ID preserving schema/database separation
    qual = ".".join(p for p in (final_db, final_schema, final_name) if p)
    if not qual:
        qual = _clean_ident(name) or "unknown"
    canonical_id = f"{final_platform}://{norm_ns}/{qual}"
    if final_env:
        canonical_id = f"{canonical_id}?env={final_env}"

    return DatasetIdentity(
        canonical_id=canonical_id,
        platform=final_platform,
        namespace=norm_ns,
        database=final_db,
        schema=final_schema,
        name=final_name,
        environment=final_env,
        uri=(uri or "").strip(),
    )


def dbt_table_identity(
    *,
    database: str | None,
    schema: str | None,
    relation: str,
    adapter: str | None = None,
    environment: str | None = None,
) -> DatasetIdentity:
    """Build a canonical `DatasetIdentity` for a dbt Table/Source/Seed."""
    plat = _clean_ident(adapter) or "warehouse"
    db = _clean_ident(database)
    sch = _clean_ident(schema)
    rel = _clean_ident(relation)
    ns = f"{plat}://local/{db}" if db else f"{plat}://local"
    return normalize_dataset_identity(
        ns,
        rel,
        platform=plat,
        database=db,
        schema=sch,
        environment=environment,
    )


@dataclass
class TableCandidate:
    """Candidate warehouse `Table` record from Neo4j used for safe matching."""

    id: str
    name: str
    relation: str = ""
    database: str = ""
    schema: str = ""
    platform: str = ""
    canonical_id: str = ""
    namespace: str = ""
    environment: str = ""
    extra_aliases: tuple[str, ...] = field(default_factory=tuple)


def match_dataset_to_table(
    dataset: DatasetIdentity,
    candidates: list[TableCandidate],
) -> tuple[TableCandidate | None, str]:
    """Safely match an external/OpenLineage dataset to an existing `Table`.

    Returns `(matched_candidate, reason)` or `(None, reason)` if unresolved/ambiguous.
    Never matches on bare table name alone when schemas are missing or conflicting.
    """
    if not candidates or not dataset.name:
        return None, "no_candidates"

    # 1. Exact canonical_id match
    exact = [c for c in candidates if c.canonical_id and c.canonical_id == dataset.canonical_id]
    if len(exact) == 1:
        return exact[0], "canonical_id"

    # 2. Match on (database, schema, table/relation) when all three are present
    ds_db = dataset.database
    ds_sch = dataset.schema
    ds_name = dataset.name

    def _cand_names(c: TableCandidate) -> set[str]:
        vals = {_clean_ident(c.relation), _clean_ident(c.name)}
        vals.update(_clean_ident(a) for a in c.extra_aliases if a)
        return {v for v in vals if v}

    if ds_db and ds_sch:
        db_sch_matches = [
            c
            for c in candidates
            if _clean_ident(c.database) == ds_db
            and _clean_ident(c.schema) == ds_sch
            and ds_name in _cand_names(c)
        ]
        if len(db_sch_matches) == 1:
            return db_sch_matches[0], "database_schema_name"
        if len(db_sch_matches) > 1:
            return None, "ambiguous_database_schema_name"

    # 3. Match on (schema, table/relation) ONLY if database is empty on at least one side
    #    (or databases agree) AND there is a single unambiguous candidate.
    if ds_sch:
        sch_matches = []
        for c in candidates:
            c_db = _clean_ident(c.database)
            c_sch = _clean_ident(c.schema)
            if c_sch != ds_sch or ds_name not in _cand_names(c):
                continue
            if ds_db and c_db and ds_db != c_db:
                continue  # Conflicting databases must never merge
            if dataset.environment and c.environment and dataset.environment != _clean_ident(c.environment):
                continue
            sch_matches.append(c)
        if len(sch_matches) == 1:
            return sch_matches[0], "schema_name"
        if len(sch_matches) > 1:
            return None, "ambiguous_schema_name"

    # 4. Same explicit non-default namespace + table name when neither side specifies conflicting schemas
    if dataset.namespace and dataset.namespace != "default" and not ds_sch:
        ns_matches = []
        for c in candidates:
            if (
                _clean_ident(c.namespace) == dataset.namespace
                and ds_name in _cand_names(c)
                and not _clean_ident(c.schema)
            ):
                ns_matches.append(c)
        if len(ns_matches) == 1:
            return ns_matches[0], "namespace_name"

    # Never merge solely on bare table name (e.g. `orders` without schema confirmation)
    return None, "unresolved"
