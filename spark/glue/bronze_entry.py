"""Glue entry point for the bronze jobs (ADR 0013): the only file that knows it runs on Glue.

Terraform uploads this script and a zip of `lhs_bronze` (passed with `--extra-py-files`) and sets
the Iceberg catalog `lhs` (Glue Data Catalog, S3FileIO) through the job's `--conf`. The job code
itself is the same `run_day` / `run_backfill` the local tests run.

Job arguments (Glue passes them as `--name value`):
  --run-mode      day | backfill (a default argument of each job)
  --landing-date  YYYY-MM-DD, required for day (given per run)
  --landing       s3://lhs-<acct>-landing        --spec  s3://lhs-<acct>-ops/jobs/.../platforms.yml
  --platform      expense_product                --region  us-west-2
  --JOB_RUN_ID    added by Glue to every run; stamped on rows as `_run_id`
"""

from __future__ import annotations

import argparse
import sys
from datetime import date

from pyspark.sql import SparkSession

from lhs_bronze.bronze import run_backfill, run_day
from lhs_bronze.landing import Landing
from lhs_bronze.spec import load_spec

CATALOG = "lhs"  # configured by the job's --conf (terraform/lakehouse/glue.tf)


def main(argv: list[str]) -> None:
    p = argparse.ArgumentParser(prog="bronze_entry")
    p.add_argument("--run-mode", choices=["day", "backfill"], required=True)
    p.add_argument("--landing-date", type=date.fromisoformat)
    p.add_argument("--landing", required=True)
    p.add_argument("--spec", required=True)
    p.add_argument("--platform", default="expense_product")
    p.add_argument("--region", required=True)
    p.add_argument("--JOB_RUN_ID", default="unknown")
    # Glue adds its own arguments (--JOB_NAME, --TempDir, ...); ignore what isn't ours.
    args, _ = p.parse_known_args(argv)
    if args.run_mode == "day" and args.landing_date is None:
        p.error("--run-mode day needs --landing-date")

    spark = SparkSession.builder.getOrCreate()
    spec = load_spec(args.spec, args.platform, region=args.region)
    landing = Landing.open(args.landing, args.platform, region=args.region)
    if args.run_mode == "day":
        written = run_day(spark, landing, spec, CATALOG, args.landing_date, args.JOB_RUN_ID)
    else:
        written = run_backfill(spark, landing, spec, CATALOG, args.JOB_RUN_ID)

    label = args.landing_date or "backfill"
    for table, rows in written.items():
        print(f"bronze {label} {table}: {rows} landing rows")


if __name__ == "__main__":
    main(sys.argv[1:])
