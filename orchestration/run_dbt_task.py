# orchestration/run_dbt_task.py

import os
import sys
import subprocess

from .config_loader import get_env


def main():
    if len(sys.argv) < 3:
        print("Usage: run_dbt_task.py <pipeline_name> <env>")
        sys.exit(1)

    pipeline_name = sys.argv[1]
    env = sys.argv[2]

    # In a real setup you might map pipeline_name to a specific dbt selection.
    # For now we just run dbt for the whole project.
    cmd = ["dbt", "run", "--project-dir", "dbt", "--target", env]

    print(f"[run_dbt_task] Running: {' '.join(cmd)} (pipeline={pipeline_name}, env={env})")
    result = subprocess.run(cmd)
    sys.exit(result.returncode)


if __name__ == "__main__":
    main()
