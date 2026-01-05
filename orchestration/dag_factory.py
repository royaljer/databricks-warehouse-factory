# orchestration/dag_factory.py

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Set, Optional

from .config_loader import load_all


@dataclass
class TableNode:
    fq_name: str          # e.g. landing_dev.cleaned.wiki_edits_clean
    layer: str            # raw | cleaned | refined
    source_refs: List[str] = field(default_factory=list)


@dataclass
class PipelineNode:
    name: str
    type: str             # dlt | dbt | sql | flink | composite
    depends_on: List[str] = field(default_factory=list)


class DagFactory:
    def __init__(self, env: Optional[str] = None):
        """
        Initialize from config_loader.load_all(env).

        load_all should return at least:
          {
            "env": "dev",
            "sources": {...},
            "tables": {...},
            "pipelines": {...},
            # optionally: "env_config": {...}
          }
        """
        cfg = load_all(env)

        self.env = cfg["env"]
        self.env_cfg = cfg.get("env_config", {})  # present if using new loader
        self.sources_cfg = cfg["sources"]
        self.tables_cfg = cfg["tables"]
        self.pipelines_cfg = cfg["pipelines"]

        # IMPORTANT: initialize these so they always exist
        self.table_nodes: Dict[str, TableNode] = {}
        self.pipeline_nodes: Dict[str, PipelineNode] = {}

    # ---------- helpers ----------

    def _build_table_id_map(self) -> Dict[str, str]:
        """
        Build a mapping from table id -> fully-qualified name.

        Uses:
          - table["id"] if present
          - otherwise table["name"]
        And resolves fq name using catalog/schema/layer defaults.
        """
        id_to_fq: Dict[str, str] = {}

        defaults = self.tables_cfg.get("defaults", {}) or {}
        default_catalog = defaults.get("catalog") or f"landing_{self.env}"

        layers = self.tables_cfg.get("layers", {}) or {}
        tables = self.tables_cfg.get("tables", []) or []

        for tbl in tables:
            tbl_id = tbl.get("id") or tbl["name"]
            name = tbl["name"]
            layer = tbl.get("layer", "raw")

            # layer-specific schema default
            layer_cfg = layers.get(layer, {}) or {}
            schema = tbl.get("schema") or layer_cfg.get("schema", "raw")

            catalog = tbl.get("catalog") or default_catalog

            fq_name = f"{catalog}.{schema}.{name}"
            id_to_fq[tbl_id] = fq_name

        return id_to_fq

    # ---------- TABLE DAG ----------

    def build_table_dag(self) -> None:
        """
        Build table nodes and their upstream references.

        Supports:
          - table.id (logical id)
          - table.depends_on (list of table ids)
          - source.type == table with ref_table_id or ref
          - source.type == dbt_model (tracked as dbt_model:<name>)
          - source.type == multi_table with refs (ids or fq names)
        """
        self.table_nodes = {}

        id_to_fq = self._build_table_id_map()
        tables = self.tables_cfg.get("tables", []) or []

        # First pass: create nodes
        for tbl in tables:
            tbl_id = tbl.get("id") or tbl["name"]
            fq_name = id_to_fq[tbl_id]
            layer = tbl.get("layer", "raw")

            self.table_nodes[fq_name] = TableNode(
                fq_name=fq_name,
                layer=layer,
                source_refs=[],
            )

        # Second pass: resolve dependencies and source refs
        for tbl in tables:
            tbl_id = tbl.get("id") or tbl["name"]
            fq_name = id_to_fq[tbl_id]
            node = self.table_nodes[fq_name]

            source_refs: List[str] = []

            # 1) explicit depends_on (table ids)
            for dep_id in tbl.get("depends_on", []) or []:
                ref_fq = id_to_fq.get(dep_id, dep_id)
                source_refs.append(ref_fq)

            # 2) source section
            source = tbl.get("source", {}) or {}
            if source:
                stype = source.get("type")
                if stype == "table":
                    # Prefer ref_table_id (logical id) if present
                    ref_table_id = source.get("ref_table_id")
                    if ref_table_id and ref_table_id in id_to_fq:
                        source_refs.append(id_to_fq[ref_table_id])
                    else:
                        # fall back to older style: fully qualified ref string
                        ref = source.get("ref")
                        if ref:
                            source_refs.append(ref)
                elif stype == "dbt_model":
                    ref = source.get("ref")
                    if ref:
                        source_refs.append(f"dbt_model:{ref}")
                elif stype == "multi_table":
                    refs = source.get("refs", []) or []
                    for r in refs:
                        # allow either table id or fq name
                        ref_fq = id_to_fq.get(r, r)
                        source_refs.append(ref_fq)

            node.source_refs = source_refs

    def get_table_dependencies(self) -> Dict[str, List[str]]:
        """Return adjacency list: table fq_name → list of upstream refs."""
        if not self.table_nodes:
            self.build_table_dag()
        return {name: node.source_refs for name, node in self.table_nodes.items()}

    # ---------- PIPELINE DAG ----------

    def build_pipeline_dag(self) -> None:
        """
        Build pipeline nodes and their dependencies.

        We treat pipeline "id" as primary, falling back to "name".
        depends_on is assumed to reference those same ids.
        """
        self.pipeline_nodes = {}

        for pipe in self.pipelines_cfg.get("pipelines", []) or []:
            if not pipe.get("enabled", True):
                continue

            pid = pipe.get("id") or pipe["name"]
            ptype = pipe["type"]
            depends_on = pipe.get("depends_on", []) or []

            self.pipeline_nodes[pid] = PipelineNode(
                name=pid,
                type=ptype,
                depends_on=depends_on,
            )

    def get_pipeline_dependencies(self) -> Dict[str, List[str]]:
        """Return adjacency list: pipeline → list of upstream pipelines."""
        if not self.pipeline_nodes:
            self.build_pipeline_dag()
        return {name: node.depends_on for name, node in self.pipeline_nodes.items()}

    # ---------- DRY RUN / VALIDATION ----------

    def validate(self) -> None:
        """Basic sanity checks: references exist, no obvious typos."""

        # Pipeline dependency sanity
        self.build_pipeline_dag()
        for name, node in self.pipeline_nodes.items():
            for dep in node.depends_on:
                if dep not in self.pipeline_nodes:
                    raise ValueError(
                        f"Pipeline '{name}' depends_on '{dep}', "
                        f"which is not a defined (enabled) pipeline."
                    )

        # Table dependency sanity
        self.build_table_dag()
        all_table_names: Set[str] = set(self.table_nodes.keys())
        dbt_refs: Set[str] = set()

        for name, node in self.table_nodes.items():
            for ref in node.source_refs:
                if ref.startswith("dbt_model:"):
                    dbt_refs.add(ref)
                elif "." in ref:
                    # Fully-qualified UC table ref
                    if ref not in all_table_names:
                        # Not fatal, but worth surfacing
                        print(
                            f"[WARN] Table {name} references upstream table {ref} "
                            f"which is not in tables config for env={self.env}"
                        )

        if dbt_refs:
            print(f"[INFO] Found dbt model dependencies: {sorted(dbt_refs)}")

        print(f"[OK] Validation complete for env={self.env}.")


def print_summary(env: Optional[str] = None) -> None:
    factory = DagFactory(env)

    factory.build_table_dag()
    factory.build_pipeline_dag()

    print(f"\n=== TABLE DAG (env={factory.env}) ===")
    for tbl, node in factory.table_nodes.items():
        print(f"{tbl}  [layer={node.layer}]")
        if node.source_refs:
            for src in node.source_refs:
                print(f"  <- {src}")

    print(f"\n=== PIPELINE DAG (env={factory.env}) ===")
    for name, node in factory.pipeline_nodes.items():
        print(f"{name}  [type={node.type}]")
        for dep in node.depends_on:
            print(f"  <- {dep}")
