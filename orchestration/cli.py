# orchestration/cli.py

import os
import argparse

from .dag_factory import DagFactory, print_summary
from .config_loader import get_env
from .jobs_factory import print_jobs_spec
from .iceberg_publisher import publish_iceberg_tables


def _cmd_validate(env: str) -> None:
    print(f"Using env={env} (DW_ENV={os.getenv('DW_ENV')!r})")
    print_summary(env)
    factory = DagFactory(env)
    factory.validate()


def _cmd_print_dag(env: str) -> None:
    print(f"Using env={env} (DW_ENV={os.getenv('DW_ENV')!r})")
    print_summary(env)


def _cmd_print_jobs_json(env: str) -> None:
    print_jobs_spec(env)


def _cmd_print_iceberg_sql(env: str) -> None:
    # dry-run mode: prints SQL and doesn’t touch Spark
    publish_iceberg_tables(env=env, dry_run=True)


def _cmd_publish_iceberg(env: str) -> None:
    # non-dry-run: executes the Iceberg publish SQL via Spark
    publish_iceberg_tables(env=env, dry_run=False)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Databricks Warehouse Factory CLI")

    parser.add_argument(
        "--env",
        help="Environment to use (dev/prod). Overrides DW_ENV.",
        choices=["dev", "prod"],
    )

    # --- subcommands (new) ---
    subparsers = parser.add_subparsers(dest="command")

    # validate = DAG summary + validation (i.e. old --dry-run)
    subparsers.add_parser(
        "validate",
        help="Print DAG summary and run validation.",
    )

    # just print DAGs, no validation
    subparsers.add_parser(
        "print-dag",
        help="Print table and pipeline DAGs without running validation.",
    )

    subparsers.add_parser(
        "print-jobs-json",
        help="Print Databricks Jobs JSON derived from pipelines config.",
    )

    subparsers.add_parser(
        "print-iceberg-sql",
        help="Print Iceberg publish SQL (no execution).",
    )

    subparsers.add_parser(
        "publish-iceberg",
        help="Execute Iceberg publish for this env.",
    )

    # --- legacy flags for backward compatibility ---
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="(Deprecated) Print DAG summary and run validation only.",
    )
    parser.add_argument(
        "--print-jobs-json",
        action="store_true",
        help="(Deprecated) Print Databricks Jobs JSON.",
    )
    parser.add_argument(
        "--print-iceberg-sql",
        action="store_true",
        help="(Deprecated) Print Iceberg publish SQL (no execution).",
    )

    args = parser.parse_args(argv)
    env = args.env or get_env()

    # Prefer subcommands if provided
    if args.command == "validate":
        _cmd_validate(env)
    elif args.command == "print-dag":
        _cmd_print_dag(env)
    elif args.command == "print-jobs-json":
        _cmd_print_jobs_json(env)
    elif args.command == "print-iceberg-sql":
        _cmd_print_iceberg_sql(env)
    elif args.command == "publish-iceberg":
        _cmd_publish_iceberg(env)

    # Fallback to legacy flags (keeps current workflow working)
    elif args.dry_run:
        _cmd_validate(env)
    elif args.print_jobs_json:
        _cmd_print_jobs_json(env)
    elif args.print_iceberg_sql:
        _cmd_print_iceberg_sql(env)
    else:
        parser.print_help()
        print(
            "\nNothing to do. Use a subcommand like 'validate' or "
            "legacy flags like --dry-run, --print-jobs-json, or --print-iceberg-sql."
        )


if __name__ == "__main__":
    main()
