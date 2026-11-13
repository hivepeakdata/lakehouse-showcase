"""Run bronze locally, or check bronze against landing.

  bronze backfill | day --date YYYY-MM-DD   write a local warehouse from a local landing tree
  bronze check                              rows per table and landing day, bronze vs landing

`check` works on a local warehouse, or on the real tables when --warehouse is `s3://...`: then
the catalog is Glue and AWS credentials come from the environment, e.g.

  eval "$(aws configure export-credentials --profile lhs-showcase-readonly --format env)"
  uv run bronze check --region us-west-2 --landing s3://lhs-<acct>-landing \\
      --warehouse s3://lhs-<acct>-lakehouse/warehouse

The Glue entry point (spark/glue/bronze_entry.py) calls the same `run_day` / `run_backfill`.
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import date
from pathlib import Path

from lhs_bronze.landing import Landing
from lhs_bronze.spec import load_spec

_REPO = Path(__file__).resolve().parents[3]


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(
        prog="bronze", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("mode", choices=["backfill", "day", "check"])
    p.add_argument("--date", type=date.fromisoformat, help="landing day (mode day)")
    p.add_argument("--landing", default=str(_REPO / "simulator/output/landing"))
    p.add_argument("--warehouse", default=str(_REPO / "spark/warehouse"))
    p.add_argument("--spec", default=str(_REPO / "simulator/config/platforms.yml"))
    p.add_argument("--platform", default="expense_product")
    p.add_argument("--region", help="AWS region, for s3:// landing or warehouse")
    args = p.parse_args(argv)
    if args.mode == "day" and args.date is None:
        p.error("day needs --date")
    remote = args.warehouse.startswith("s3://")
    if remote and args.mode != "check":
        p.error("only check runs against the real tables; Glue runs day and backfill")
    if args.region:
        env_region = os.environ.get("AWS_REGION")
        if env_region and env_region != args.region:
            p.error(f"--region {args.region} disagrees with AWS_REGION={env_region}")
        os.environ["AWS_REGION"] = args.region  # Spark's S3FileIO and Glue client read it

    from lhs_bronze.bronze import run_backfill, run_day
    from lhs_bronze.check import compare
    from lhs_bronze.session import CATALOG, glue_session, local_session

    spec = load_spec(args.spec, args.platform)
    landing = Landing.open(args.landing, args.platform, region=args.region)
    spark = glue_session(args.warehouse) if remote else local_session(args.warehouse)

    if args.mode == "check":
        results = compare(spark, CATALOG, landing, spec)
        for r in results:
            days = r.mismatched_days
            if r.problem:
                status = f"FAILED: {r.problem}"
            elif days:
                status = f"{len(days)} day(s) differ, first {days[0]}"
            else:
                status = "OK"
            print(
                f"  {r.table:<26} landing {sum(r.landing.values()):>10,}"
                f"  bronze {sum(r.bronze.values()):>10,}  days {len(r.landing):>5}  {status}"
            )
        sys.exit(0 if all(r.ok for r in results) else 1)

    if args.mode == "day":
        written = run_day(spark, landing, spec, CATALOG, args.date, run_id="local")
    else:
        written = run_backfill(spark, landing, spec, CATALOG, run_id="local")
    for table, rows in written.items():
        print(f"  {table:<28} {rows:>10,} rows")


if __name__ == "__main__":
    main()
