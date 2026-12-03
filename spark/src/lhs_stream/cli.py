"""`stream check`: compare streamed landing days with bronze (ADR 0033).

  stream check --day 2026-10-15 [--day ...]
  stream check --from 2026-10-15 --to 2026-10-21

Against a local warehouse, or the real tables when --warehouse is `s3://...`: then the catalog
is Glue and AWS credentials come from the environment, e.g.

  eval "$(aws configure export-credentials --profile lhs-showcase-readonly --format env)"
  uv run stream check --region us-west-2 --warehouse s3://lhs-<acct>-lakehouse/warehouse \\
      --from 2026-10-15 --to 2026-10-21

The streaming job itself runs on Glue (spark/glue/stream_entry.py), which can also run this
check (`--run-mode check`).
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import date, timedelta
from pathlib import Path

from lhs_bronze.spec import load_spec

_REPO = Path(__file__).resolve().parents[3]


def days_from(days: list[date] | None, first: date | None, last: date | None) -> list[date]:
    out = set(days or [])
    if first or last:
        if not (first and last) or last < first:
            raise ValueError("--from and --to go together, --from first")
        out.update(first + timedelta(n) for n in range((last - first).days + 1))
    return sorted(out)


def run_checks(spark, catalog: str, spec, days: list[date]) -> bool:
    from lhs_stream.check import check_day

    ok = True
    for day in days:
        result = check_day(spark, catalog, spec, day)
        print(f"stream check {result.summary()}", flush=True)
        ok &= result.ok
    print(f"stream check {'passed' if ok else 'FAILED'} for {len(days)} day(s)", flush=True)
    return ok


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(
        prog="stream", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("mode", choices=["check"])
    p.add_argument("--day", type=date.fromisoformat, action="append", help="a landing day")
    p.add_argument("--from", dest="first", type=date.fromisoformat)
    p.add_argument("--to", dest="last", type=date.fromisoformat)
    p.add_argument("--warehouse", default=str(_REPO / "spark/warehouse"))
    p.add_argument("--spec", default=str(_REPO / "simulator/config/platforms.yml"))
    p.add_argument("--platform", default="expense_product")
    p.add_argument("--region", help="AWS region, for an s3:// warehouse")
    args = p.parse_args(argv)
    try:
        days = days_from(args.day, args.first, args.last)
    except ValueError as e:
        p.error(str(e))
    if not days:
        p.error("give --day or --from/--to")
    if args.region:
        env_region = os.environ.get("AWS_REGION")
        if env_region and env_region != args.region:
            p.error(f"--region {args.region} disagrees with AWS_REGION={env_region}")
        os.environ["AWS_REGION"] = args.region  # Spark's S3FileIO and Glue client read it

    from lhs_bronze.session import CATALOG, glue_session, local_session

    spec = load_spec(args.spec, args.platform)
    remote = args.warehouse.startswith("s3://")
    spark = (
        glue_session(args.warehouse, "lhs-stream-check")
        if remote
        else local_session(args.warehouse, "lhs-stream-check")
    )
    sys.exit(0 if run_checks(spark, CATALOG, spec, days) else 1)


if __name__ == "__main__":
    main()
