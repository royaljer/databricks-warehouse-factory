# dlt/ingestion_pipeline.py

import os
from typing import Dict, Any

import dlt
from pyspark.sql import DataFrame, functions as F

# We assume your repo is checked out so that "orchestration" is importable
from orchestration.config_loader import load_sources, get_env


# -------------------------------------------------------------------
# CONFIG & FILTERING
# -------------------------------------------------------------------

ENV = get_env()  # reads DW_ENV or defaults to "dev"

# Optional: limit to one logical pipeline group
PIPELINE_NAME = os.getenv("DWF_PIPELINE_NAME")  # e.g. "landing_dev_ingestion"

_sources_cfg = load_sources(ENV)
_defaults = _sources_cfg.get("defaults", {})
_file_sources = _sources_cfg.get("file_sources", []) or []
_kafka_sources = _sources_cfg.get("kafka_sources", []) or []


def _matches_pipeline(source_cfg: Dict[str, Any]) -> bool:
    """Return True if this source belongs to the current pipeline (if set)."""
    if not PIPELINE_NAME:
        return True
    dlt_cfg = source_cfg.get("dlt", {})
    return dlt_cfg.get("pipeline_name") == PIPELINE_NAME


def _checkpoint_location(source_cfg: Dict[str, Any]) -> str:
    if "checkpoint_location" in source_cfg:
        return source_cfg["checkpoint_location"]
    root = _defaults.get("checkpoint_root")
    if not root:
        raise ValueError("checkpoint_root must be set in defaults or per-source config.")
    name = source_cfg["name"]
    return root.rstrip("/") + f"/{name}/"


# -------------------------------------------------------------------
# EXPECTATIONS HELPER
# -------------------------------------------------------------------

def _build_expectations_dict(source_cfg: Dict[str, Any]) -> Dict[str, str]:
    """
    Build a dict of {expectation_name: condition_sql} from the YAML.
    This can be passed to dlt.expect_all(...)
    """
    exps = source_cfg.get("expectations", [])
    return {e["name"]: e["condition"] for e in exps}


# -------------------------------------------------------------------
# FACTORY HELPERS TO CREATE DLT TABLES
# -------------------------------------------------------------------

def _register_file_source(source_cfg: Dict[str, Any]) -> None:
    """
    Dynamically create a DLT table for a file source using Auto Loader,
    based on a single file_sources entry in sources.<env>.yml.
    """
    if not _matches_pipeline(source_cfg):
        return

    target_table = source_cfg["target_table"]             # logical table name
    table_name = target_table                             # used in UC schema
    description = source_cfg.get("description", "")
    path = source_cfg["path"]
    fmt = source_cfg["format"]
    options = {}
    options.update(_defaults.get("file_format_options", {}))
    options.update(source_cfg.get("options", {}))

    checkpoint = _checkpoint_location(source_cfg)
    expectations = _build_expectations_dict(source_cfg)

    def _table_fn() -> DataFrame:
        df = (
            spark.readStream
                .format("cloudFiles")
                .option("cloudFiles.format", fmt)
                .option("cloudFiles.schemaLocation", checkpoint.rstrip("/") + "/schema")
                .options(**options)
                .load(path)
        )

        # Add ingestion metadata column(s)
        df = df.withColumn("ingest_ts", F.current_timestamp())
        df = df.withColumn("ingest_date", F.to_date("ingest_ts"))

        return df

    # Apply DLT decorators dynamically
    f = dlt.table(
        name=table_name,
        comment=description,
        partition_cols=source_cfg.get("partition_by", []),
    )(_table_fn)

    if expectations:
        # This wraps the table with all expectations at once
        f = dlt.expect_all(expectations)(f)

    # Expose the function at module level so DLT can see it
    globals()[f"{table_name}_file_table"] = f


def _register_kafka_source(source_cfg: Dict[str, Any]) -> None:
    """
    Dynamically create a DLT table for a Kafka source, based on a
    kafka_sources entry in sources.<env>.yml.
    """
    if not _matches_pipeline(source_cfg):
        return

    target_table = source_cfg["target_table"]
    table_name = target_table
    description = source_cfg.get("description", "")

    kafka_cfg = source_cfg["kafka"]
    bootstrap = kafka_cfg["bootstrap_servers"]
    topic = kafka_cfg["topic"]

    kafka_options = {}
    kafka_options.update(_defaults.get("kafka_options", {}))
    kafka_options.update(kafka_cfg.get("options", {}))

    key_col = kafka_cfg.get("key_column", "kafka_key")
    value_col = kafka_cfg.get("value_column", "raw_json")
    ts_col = kafka_cfg.get("timestamp_column", "kafka_ts")

    checkpoint = _checkpoint_location(source_cfg)
    expectations = _build_expectations_dict(source_cfg)

    def _table_fn() -> DataFrame:
        df = (
            spark.readStream
                .format("kafka")
                .option("kafka.bootstrap.servers", bootstrap)
                .option("subscribe", topic)
                .options(**kafka_options)
                .load()
        )

        # Rename / cast Kafka columns to something sane for downstream use
        df = df.selectExpr(
            "CAST(key AS STRING)   as " + key_col,
            "CAST(value AS STRING) as " + value_col,
            "timestamp              as " + ts_col,
        )

        df = df.withColumn("ingest_ts", F.current_timestamp())
        df = df.withColumn("ingest_date", F.to_date("ingest_ts"))

        return df

    f = dlt.table(
        name=table_name,
        comment=description,
        partition_cols=source_cfg.get("partition_by", []),
    )(_table_fn)

    if expectations:
        f = dlt.expect_all(expectations)(f)

    globals()[f"{table_name}_kafka_table"] = f


# -------------------------------------------------------------------
# REGISTER ALL SOURCES FOR THIS PIPELINE
# -------------------------------------------------------------------

for src in _file_sources:
    if src.get("enabled", True):
        _register_file_source(src)

for src in _kafka_sources:
    if src.get("enabled", True):
        _register_kafka_source(src)
