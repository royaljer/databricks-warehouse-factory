# orchestration/run_sql_task.py

import sys
from pyspark.sql import SparkSession

from .config_loader import get_env, load_tables


def main():
    if len(sys.argv) < 3:
        print("Usage: run_sql_task.py <pipeline_name> <env>")
        sys.exit(1)

    pipeline_name = sys.argv[1]
    env = sys.argv[2]

    spark = SparkSession.builder.getOrCreate()
    tables_cfg = load_tables(env)

    # Here you could generate SQL dynamically based on expose_as_iceberg flags.
    # For now, just log which tables would be exposed.
    iceberg_tables = [
        t for t in tables_cfg.get("tables", [])
        if t.get("expose_as_iceberg")
    ]

    print(f"[run_sql_task] env={env}, pipeline={pipeline_name}")
    print("[run_sql_task] Tables marked expose_as_iceberg:")
    for t in iceberg_tables:
        print(f"  - {t['name']} ({t.get('catalog')}.{t.get('schema')}.{t['name']})")

    # TODO: execute actual CREATE TABLE ... USING ICEBERG AS SELECT ... statements.


if __name__ == "__main__":
    main()
