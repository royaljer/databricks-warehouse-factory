# orchestration/iceberg_publisher.py

from dataclasses import dataclass
from typing import List, Optional, Dict, Any

from .config_loader import load_tables, get_env


@dataclass
class IcebergPublishSpec:
    source_catalog: str
    source_schema: str
    source_table: str

    target_catalog: str
    target_schema: str
    target_table: str


def _parse_fq_table(catalog: str, schema: str, name: str) -> str:
    return f"{catalog}.{schema}.{name}"


def _build_publish_specs(env: Optional[str] = None) -> List[IcebergPublishSpec]:
    env = env or get_env()
    tables_cfg = load_tables(env)

    specs: List[IcebergPublishSpec] = []

    defaults = tables_cfg.get("defaults", {})
    default_catalog = defaults.get("catalog", f"landing_{env}")
    default_refined_schema = defaults.get("refined_schema", "refined")

    for t in tables_cfg.get("tables", []):
        if not t.get("expose_as_iceberg", False):
            continue

        src_catalog = t.get("catalog", default_catalog)
        src_schema = t.get("schema", default_refined_schema)
        src_name = t["name"]

        iceberg_cfg: Dict[str, Any] = t.get("iceberg", {})

        tgt_catalog = iceberg_cfg.get("catalog", src_catalog)
        tgt_schema = iceberg_cfg.get("schema", src_schema)
        tgt_name = iceberg_cfg.get("table_name", src_name)

        specs.append(
            IcebergPublishSpec(
                source_catalog=src_catalog,
                source_schema=src_schema,
                source_table=src_name,
                target_catalog=tgt_catalog,
                target_schema=tgt_schema,
                target_table=tgt_name,
            )
        )

    return specs


def generate_iceberg_sql(env: Optional[str] = None) -> List[str]:
    env = env or get_env()
    specs = _build_publish_specs(env)
    statements: List[str] = []

    for spec in specs:
        src = _parse_fq_table(
            spec.source_catalog,
            spec.source_schema,
            spec.source_table,
        )
        tgt = _parse_fq_table(
            spec.target_catalog,
            spec.target_schema,
            spec.target_table,
        )

        stmt = f"""
CREATE OR REPLACE TABLE {tgt}
USING ICEBERG
AS
SELECT *
FROM {src}
"""
        statements.append(stmt.strip())

    return statements


def publish_iceberg_tables(env: Optional[str] = None, dry_run: bool = False) -> None:
    env = env or get_env()
    statements = generate_iceberg_sql(env)

    if dry_run:
        print(f"[ICEBERG] Dry-run for env={env}:")
        if not statements:
            print("  No tables marked expose_as_iceberg.")
            return
        for stmt in statements:
            print("----")
            print(stmt)
        return

    # Real execution path will be used inside Databricks with SparkSession
    from pyspark.sql import SparkSession  # imported lazily

    spark = SparkSession.builder.getOrCreate()

    if not statements:
        print(f"[ICEBERG] No tables to publish for env={env}.")
        return

    for stmt in statements:
        print("[ICEBERG] Executing:")
        print(stmt)
        spark.sql(stmt)

    print(f"[ICEBERG] Completed publishing {len(statements)} Iceberg tables for env={env}.")
