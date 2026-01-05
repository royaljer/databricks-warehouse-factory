# config_loader.py (refactored for logical + env)

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List

import yaml

ROOT_DIR = Path(__file__).resolve().parent.parent
CONFIG_DIR = ROOT_DIR / "configs"
LOGICAL_DIR = CONFIG_DIR / "logical"
ENVS_DIR = CONFIG_DIR / "envs"


def _load_yaml(path: Path) -> dict:
    with path.open() as f:
        return yaml.safe_load(f) or {}


def get_env() -> str:
    """Return current environment (dev/prod/etc.), default dev."""
    return os.getenv("DW_ENV", "dev")


# --- dataclasses for clarity ---


@dataclass
class EnvConfig:
    name: str
    raw: Dict[str, Any]


@dataclass
class EffectiveConfig:
    env: EnvConfig
    sources: Dict[str, Any]
    tables: Dict[str, Any]
    pipelines: Dict[str, Any]


# --- loaders for new layout ---


def load_env_config(env: str | None = None) -> EnvConfig:
    env = env or get_env()
    path = ENVS_DIR / f"{env}.yml"
    if not path.exists():
        # allow missing env file for now, return empty stub
        return EnvConfig(name=env, raw={})
    raw = _load_yaml(path)
    return EnvConfig(name=raw.get("env", env), raw=raw)


def load_logical_sources() -> Dict[str, Any]:
    path = LOGICAL_DIR / "sources.yml"
    if not path.exists():
        return {}
    return _load_yaml(path)


def load_logical_tables() -> Dict[str, Any]:
    path = LOGICAL_DIR / "tables.yml"
    if not path.exists():
        return {}
    return _load_yaml(path)


def load_logical_pipelines() -> Dict[str, Any]:
    path = LOGICAL_DIR / "pipelines.yml"
    if not path.exists():
        return {}
    return _load_yaml(path)


# --- apply env → logical ---

def _apply_env_to_sources(
    logical: Dict[str, Any], env_cfg: EnvConfig
) -> Dict[str, Any]:
    """
    Combine logical sources with env-specific overrides and storage profiles.

    Rules:
      - env.sources.<kind>.<id> (or name) overrides logical entries (shallow merge)
      - storage.default_profile + storage.profiles.* define data_root & checkpoint_root
      - If file_source has landing_subpath and no path, compute:
          path = data_root + "/" + landing_subpath
      - If (file_source or kafka_source) has checkpoint_subdir and no checkpoint_location, compute:
          checkpoint_location = checkpoint_root + "/" + checkpoint_subdir
    """
    out = dict(logical)
    env_sources = env_cfg.raw.get("sources", {}) or {}

    # --- storage profile resolution ---

    storage_cfg = env_cfg.raw.get("storage", {}) or {}
    storage_profiles = storage_cfg.get("profiles", {}) or {}
    default_storage_profile_name = storage_cfg.get("default_profile")

    def resolve_storage_profile_name(item: Dict[str, Any]) -> Optional[str]:
        # Optional per-source override:
        #   storage_profile_ref: "s3_dev_landing"
        ref = item.get("storage_profile_ref")
        if ref and ref in storage_profiles:
            return ref
        return default_storage_profile_name

    def compose_paths(item: Dict[str, Any]) -> Dict[str, Any]:
        item = dict(item)
        profile_name = resolve_storage_profile_name(item)
        profile = storage_profiles.get(profile_name, {}) if profile_name else {}

        data_root = profile.get("data_root")
        checkpoint_root = profile.get("checkpoint_root")

        # 1) file sources: landing_subpath -> path
        landing_subpath = item.get("landing_subpath")
        if landing_subpath and not item.get("path") and data_root:
            item["path"] = (
                data_root.rstrip("/") + "/" + landing_subpath.lstrip("/")
            )

        # 2) file/kafka: checkpoint_subdir -> checkpoint_location
        checkpoint_subdir = item.get("checkpoint_subdir")
        if checkpoint_subdir and not item.get("checkpoint_location") and checkpoint_root:
            item["checkpoint_location"] = (
                checkpoint_root.rstrip("/") + "/" + checkpoint_subdir.strip("/")
            )

        return item

    # --- merge logical + env overrides, then apply storage composition ---

    for kind in ("file_sources", "kafka_sources"):
        logical_list: List[Dict[str, Any]] = out.get(kind, []) or []
        overrides_for_kind: Dict[str, Any] = env_sources.get(kind, {}) or {}

        merged_list: List[Dict[str, Any]] = []
        for item in logical_list:
            item = dict(item)
            ident = item.get("id") or item.get("name")

            if ident and ident in overrides_for_kind:
                override = overrides_for_kind[ident]
                item.update(override)

            # now compose storage-aware fields
            item = compose_paths(item)
            merged_list.append(item)

        out[kind] = merged_list

    return out



def _apply_env_to_tables(
    logical: Dict[str, Any], env_cfg: EnvConfig
) -> Dict[str, Any]:
    out = dict(logical)
    uc_cfg = env_cfg.raw.get("unity_catalog", {})
    catalogs_map = uc_cfg.get("catalogs", {})

    tables = []
    for t in out.get("tables", []):
        t = dict(t)
        catalog_ref = t.get("catalog_ref")
        if catalog_ref and catalog_ref in catalogs_map:
            t["catalog"] = catalogs_map[catalog_ref]
        # also resolve iceberg.catalog_ref → iceberg.catalog
        iceberg = dict(t.get("iceberg", {}) or {})
        iceberg_catalog_ref = iceberg.get("catalog_ref")
        if iceberg_catalog_ref and iceberg_catalog_ref in catalogs_map:
            iceberg["catalog"] = catalogs_map[iceberg_catalog_ref]
        if iceberg:
            t["iceberg"] = iceberg
        tables.append(t)

    out["tables"] = tables
    return out


def _apply_env_to_pipelines(
    logical: Dict[str, Any], env_cfg: EnvConfig
) -> Dict[str, Any]:
    out = dict(logical)
    env_pipes = env_cfg.raw.get("pipelines", {})

    dlt_defaults = env_pipes.get("dlt_defaults", {})
    sql_defaults = env_pipes.get("sql_defaults", {})

    pipelines = []
    for p in out.get("pipelines", []):
        p = dict(p)
        rt = dict(p.get("runtime", {}) or {})

        if p.get("type") == "dlt":
            # env-level defaults for DLT
            rt.setdefault("cluster_policy", dlt_defaults.get("cluster_policy"))
            rt.setdefault("photon", dlt_defaults.get("photon"))
            rt.setdefault("max_workers", dlt_defaults.get("max_workers"))
            rt.setdefault("edition", dlt_defaults.get("edition"))
        elif p.get("type") == "sql":
            rt.setdefault("warehouse", sql_defaults.get("warehouse"))

        p["runtime"] = rt
        pipelines.append(p)

    out["pipelines"] = pipelines
    return out


def load_effective_config(env: str | None = None) -> EffectiveConfig:
    env_cfg = load_env_config(env)

    logical_sources = load_logical_sources()
    logical_tables = load_logical_tables()
    logical_pipelines = load_logical_pipelines()

    sources = _apply_env_to_sources(logical_sources, env_cfg)
    tables = _apply_env_to_tables(logical_tables, env_cfg)
    pipelines = _apply_env_to_pipelines(logical_pipelines, env_cfg)

    return EffectiveConfig(
        env=env_cfg,
        sources=sources,
        tables=tables,
        pipelines=pipelines,
    )

def load_all(env: str | None = None) -> dict:
    cfg = load_effective_config(env)
    return {
        "env": cfg.env.name,
        "env_config": cfg.env.raw,
        "sources": cfg.sources,
        "tables": cfg.tables,
        "pipelines": cfg.pipelines,
    }

def load_sources(env: str | None = None) -> dict:
    """
    Backwards-compatible shim.

    Returns the merged logical+env sources config for the given env.
    """
    cfg = load_effective_config(env)
    return cfg.sources


def load_tables(env: str | None = None) -> dict:
    """
    Backwards-compatible shim.

    Returns the merged logical+env tables config for the given env.
    """
    cfg = load_effective_config(env)
    return cfg.tables


def load_pipelines(env: str | None = None) -> dict:
    """
    Backwards-compatible shim.

    Returns the merged logical+env pipelines config for the given env.
    """
    cfg = load_effective_config(env)
    return cfg.pipelines
