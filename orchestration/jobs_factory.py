# orchestration/jobs_factory.py

from __future__ import annotations

import json
from typing import Dict, Any, List, Optional

from .config_loader import load_all, get_env


def _pipeline_id(p: Dict[str, Any]) -> str:
    """Prefer logical id, fall back to name."""
    return p.get("id") or p["name"]


def _cli_python_file_path() -> str:
    """
    Path to the CLI entrypoint as seen by Databricks.

    For Databricks Repos you'll probably want something like:
      file:/Workspace/Repos/<user-or-group>/databricks-warehouse-factory/orchestration/cli.py

    For now we keep it as a relative path, which is fine for local JSON
    generation and easy for you to tweak before importing to Databricks.
    """
    return "orchestration/cli.py"


def _resolve_compute(env_cfg: Dict[str, Any]) -> Dict[str, Any]:
    """
    Decide how compute should be represented in the Jobs JSON.

    Returns:
      {
        "job_clusters": [...],   # list for the top-level job spec (may be empty)
        "task_cluster_key": str | None,  # job_cluster_key tasks should use, or None
      }
    """
    profiles = env_cfg.get("compute_profiles", {}) or {}
    jobs_cfg = env_cfg.get("jobs", {}) or {}

    profile_name = jobs_cfg.get("default_compute_profile")
    if profile_name and profile_name in profiles:
        profile = profiles[profile_name]
        ptype = profile.get("type")

        # Classic job cluster: emit job_clusters and give tasks a key to use.
        if ptype == "job_cluster":
            new_cluster = profile.get("new_cluster", {})
            return {
                "job_clusters": [
                    {
                        "job_cluster_key": "shared_job_cluster",
                        "new_cluster": new_cluster,
                    }
                ],
                "task_cluster_key": "shared_job_cluster",
            }

        # Serverless Jobs compute: do not define job_clusters, and do not
        # attach job_cluster_key; you'll pick Serverless in the UI/API.
        if ptype == "serverless_job":
            return {
                "job_clusters": [],
                "task_cluster_key": None,
            }

        # Other types (dlt_managed, sql_warehouse) are informative here for now.
        # We don't need to attach them to job clusters directly.
        # Fall through to legacy behavior.
        # (You can extend this later as needed.)

    # Legacy fallback: look for jobs.default_job_cluster
    default_job_cluster = jobs_cfg.get("default_job_cluster", {})
    if default_job_cluster:
        return {
            "job_clusters": [
                {
                    "job_cluster_key": "shared_job_cluster",
                    "new_cluster": default_job_cluster,
                }
            ],
            "task_cluster_key": "shared_job_cluster",
        }

    # Ultimate fallback: no job_clusters, no task_cluster_key
    # (you'll configure compute manually in the UI)
    return {
        "job_clusters": [],
        "task_cluster_key": None,
    }


def build_jobs_spec(env: Optional[str] = None) -> Dict[str, Any]:
    """
    Build a Databricks multi-task job spec from merged env+logical config.

    Behavior:
      - DLT pipelines (type == 'dlt'):
          → pipeline_task with placeholder pipeline_id
      - dbt pipelines (type == 'dbt'):
          → spark_python_task
      - sql pipelines (type == 'sql'):
          → spark_python_task

        Specifically for the Iceberg publish pipeline (id/name 'publish_iceberg'),
        the spark_python_task will call:

          python orchestration/cli.py publish-iceberg --env <env>
    """
    env = env or get_env()
    cfg = load_all(env)

    env_name: str = cfg["env"]
    env_cfg: Dict[str, Any] = cfg.get("env_config", {})
    pipelines_cfg: Dict[str, Any] = cfg["pipelines"]

    job_name = f"dwf-{env_name}"

    compute_cfg = _resolve_compute(env_cfg)
    job_clusters: List[Dict[str, Any]] = compute_cfg["job_clusters"]
    task_cluster_key: Optional[str] = compute_cfg["task_cluster_key"]

    pipelines_meta: Dict[str, Any] = env_cfg.get("pipelines", {}) or {}
    pipeline_ids: Dict[str, str] = pipelines_meta.get("ids", {}) or {}

    tasks: List[Dict[str, Any]] = []

    for p in pipelines_cfg.get("pipelines", []) or []:
        if not p.get("enabled", True):
            continue

        pid = _pipeline_id(p)
        ptype = p["type"]
        depends_on_cfg = p.get("depends_on", []) or []
        depends_on = [{"task_key": dep} for dep in depends_on_cfg]

        task: Dict[str, Any] = {"task_key": pid}
        if depends_on:
            task["depends_on"] = depends_on

        # DLT pipelines → pipeline_task (no cluster needed; DLT manages compute)
        if ptype == "dlt":
            # Look up the pipeline_id from envs/<env>.yml → pipelines.ids
            pipeline_id = pipeline_ids.get(
                pid,
                f"REPLACE_WITH_{pid}_PIPELINE_ID",  # fallback if not configured yet
            )

            task["pipeline_task"] = {
                "pipeline_id": pipeline_id
            }
        # dbt pipelines → spark_python_task calling CLI (stub for now)
        elif ptype == "dbt":
            if task_cluster_key:
                task["job_cluster_key"] = task_cluster_key

            task["spark_python_task"] = {
                "python_file": _cli_python_file_path(),
                "parameters": [
                    # later you can change this to "run-dbt"
                    "print-dag",
                    "--env",
                    env_name,
                ],
            }

        # sql pipelines → spark_python_task
        elif ptype == "sql":
            if task_cluster_key:
                task["job_cluster_key"] = task_cluster_key

            if pid == "publish_iceberg":
                # Iceberg publish step → CLI publish-iceberg
                task["spark_python_task"] = {
                    "python_file": _cli_python_file_path(),
                    "parameters": [
                        "publish-iceberg",
                        "--env",
                        env_name,
                    ],
                }
            else:
                # Generic sql pipeline – print SQL (or later: execute)
                task["spark_python_task"] = {
                    "python_file": _cli_python_file_path(),
                    "parameters": [
                        "print-iceberg-sql",
                        "--env",
                        env_name,
                    ],
                }

        else:
            # You can extend this for flink / composite types later
            continue

        tasks.append(task)

    job_spec: Dict[str, Any] = {
        "name": job_name,
        "tasks": tasks,
    }

    if job_clusters:
        job_spec["job_clusters"] = job_clusters

    return job_spec


def print_jobs_spec(env: Optional[str] = None) -> None:
    spec = build_jobs_spec(env)
    print(json.dumps(spec, indent=2))
