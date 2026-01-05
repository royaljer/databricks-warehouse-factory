# dlt/cleaned_pipeline.py

import os
from typing import Dict, Any, List

import dlt
from pyspark.sql import DataFrame, functions as F, types as T

from orchestration.config_loader import load_tables, load_pipelines, get_env

# -------------------------------------------------------------------
# ENV & PIPELINE SELECTION
# -------------------------------------------------------------------

ENV = get_env()  # DW_ENV or "dev" by default
PIPELINE_NAME = os.getenv("DWF_PIPELINE_NAME")  # e.g. "landing_dev_cleaned"

_tables_cfg = load_tables(ENV)
_pipelines_cfg = load_pipelines(ENV)


def _get_selected_table_names_for_this_pipeline() -> List[str]:
    """
    Find this pipeline in pipelines.<env>.yml and return the table names
    explicitly included under selection.tables.include.
    """
    if not PIPELINE_NAME:
        # If no name is specified, default to "all cleaned tables"
        return [t["name"] for t in _tables_cfg.get("tables", [])
                if t.get("layer") == "cleaned"]

    for p in _pipelines_cfg.get("pipelines", []):
        if p.get("name") == PIPELINE_NAME and p.get("enabled", True):
            selection = p.get("selection", {})
            tbl_sel = selection.get("tables", {})
            include = tbl_sel.get("include") or []
            include_layers = tbl_sel.get("include_layers") or []
            names: List[str] = include[:]

            if include_layers:
                for t in _tables_cfg.get("tables", []):
                    if t.get("layer") in include_layers and t["name"] not in names:
                        names.append(t["name"])
            return names

    # Fallback: nothing matched
    return []


_SELECTED_TABLE_NAMES = set(_get_selected_table_names_for_this_pipeline())


def _iter_cleaned_tables():
    for tbl in _tables_cfg.get("tables", []):
        if tbl.get("layer") != "cleaned":
            continue
        if _SELECTED_TABLE_NAMES and tbl["name"] not in _SELECTED_TABLE_NAMES:
            continue
        yield tbl


# -------------------------------------------------------------------
# TRANSFORM IMPLEMENTATIONS (EXAMPLE: WIKI EDITS)
# -------------------------------------------------------------------

def transform_wiki_edits_clean(df: DataFrame) -> DataFrame:
    """
    Example transform for landing_dev.cleaned.wiki_edits_clean.

    Assumes upstream raw table has:
      - raw_json: STRING
      - ingest_ts, ingest_date

    Adjust this schema to match your actual wiki event payload.
    """
    schema = T.StructType([
        T.StructField("id", T.StringType()),
        T.StructField("wiki", T.StringType()),
        T.StructField("title", T.StringType()),
        T.StructField("user", T.StringType()),
        T.StructField("bot", T.BooleanType()),
        T.StructField("timestamp", T.LongType()),  # epoch seconds
        T.StructField("comment", T.StringType()),
        T.StructField("minor", T.BooleanType()),
        T.StructField("length", T.StructType([
            T.StructField("old", T.LongType()),
            T.StructField("new", T.LongType()),
        ])),
    ])

    parsed = F.from_json("raw_json", schema).alias("e")

    df = df.select("ingest_ts", "ingest_date", parsed)
    df = df.select(
        "ingest_ts",
        "ingest_date",
        "e.id",
        "e.wiki",
        F.col("e.title").alias("page_title"),
        "e.user",
        "e.bot",
        "e.comment",
        "e.minor",
        F.col("e.length.old").alias("length_old"),
        F.col("e.length.new").alias("length_new"),
        (F.col("e.length.new") - F.col("e.length.old")).alias("edit_size"),
        (F.col("e.timestamp").cast("timestamp")).alias("event_ts"),
    )

    df = df.withColumn("event_date", F.to_date("event_ts"))
    return df


def transform_wiki_edits_agg_minute(df: DataFrame) -> DataFrame:
    """
    Example aggregation: edits per wiki per 1-minute window.

    Assumes df has:
      - event_ts: TIMESTAMP
      - wiki: STRING
    """
    df = df.withWatermark("event_ts", "10 minutes")

    agg = (
        df.groupBy(
            F.window("event_ts", "1 minute").alias("minute_window"),
            F.col("wiki"),
        )
        .agg(F.count("*").alias("edit_count"))
    )

    result = agg.select(
        F.col("wiki"),
        F.col("minute_window.start").alias("window_start"),
        F.col("minute_window.end").alias("window_end"),
        F.col("edit_count"),
        F.to_date("minute_window.start").alias("event_date"),
    )

    return result


TRANSFORMS = {
    "wiki_edits_clean": transform_wiki_edits_clean,
    "wiki_edits_agg_minute": transform_wiki_edits_agg_minute,
}


def _apply_transform(table_name: str, df: DataFrame) -> DataFrame:
    fn = TRANSFORMS.get(table_name)
    if fn is None:
        # default: identity / pass-through
        return df
    return fn(df)


# -------------------------------------------------------------------
# EXPECTATIONS HELPER
# -------------------------------------------------------------------

def _build_expectations_dict(table_cfg: Dict[str, Any]) -> Dict[str, str]:
    dlt_cfg = table_cfg.get("dlt", {})
    exps = dlt_cfg.get("expectations", [])
    return {e["name"]: e["condition"] for e in exps}


# -------------------------------------------------------------------
# DLT TABLE REGISTRATION FOR CLEANED LAYER
# -------------------------------------------------------------------

def _register_cleaned_table(table_cfg: Dict[str, Any]) -> None:
    """
    For a cleaned-layer table entry in tables.<env>.yml, create a DLT
    streaming table that reads from its upstream ref and applies transforms.
    """
    name = table_cfg["name"]
    description = table_cfg.get("description", "")
    source = table_cfg.get("source", {})
    stype = source.get("type")
    refs = []

    if stype == "table":
        refs = [source["ref"]]
    elif stype == "multi_table":
        refs = source.get("refs", [])
    else:
        # For dbt_model, etc., we don't handle here (belongs in dbt)
        return

    if not refs:
        raise ValueError(f"Cleaned table {name} has no upstream refs.")

    # For now we assume a single upstream table; extend as needed
    upstream = refs[0]

    expectations = _build_expectations_dict(table_cfg)
    partition_by = table_cfg.get("partition_by", [])

    def _table_fn() -> DataFrame:
        df = spark.readStream.table(upstream)  # read from Delta table in UC
        df = _apply_transform(name, df)
        return df

    f = dlt.table(
        name=name,
        comment=description,
        partition_cols=partition_by,
    )(_table_fn)

    if expectations:
        f = dlt.expect_all(expectations)(f)

    globals()[f"{name}_cleaned_table"] = f


for tbl_cfg in _iter_cleaned_tables():
    _register_cleaned_table(tbl_cfg)
