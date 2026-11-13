"""Run bronze locally: `bronze backfill` or `bronze day --date YYYY-MM-DD`.

Reads a local landing tree and writes Iceberg tables into a local warehouse directory. The Glue
entry point (slice 2) calls the same `run_day` / `run_backfill`.
"""

from __future__ import annotations

import argparse
from datetime import date
from pathlib import Path

from lhs_bronze.bronze import run_backfill, run_day
from lhs_bronze.landing import Landing
from lhs_bronze.spec import load_spec

_REPO = Path(__file__).resolve().parents[3]


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="bronze", description=__doc__)
    p.add_argument("mode", choices=["backfill", "day"])
    p.add_argument("--date", type=date.fromisoformat, help="landing day (mode day)")
    p.add_argument("--landing", default=str(_REPO / "simulator/output/landing"))
    p.add_argument("--warehouse", default=str(_REPO / "spark/warehouse"))
    p.add_argument("--spec", default=str(_REPO / "simulator/config/platforms.yml"))
    p.add_argument("--platform", default="expense_product")
    args = p.parse_args(argv)
    if args.mode == "day" and args.date is None:
        p.error("day needs --date")

    from lhs_bronze.session import CATALOG, local_session

    spec = load_spec(args.spec, args.platform)
    landing = Landing.open(args.landing, args.platform)
    spark = local_session(args.warehouse)
    if args.mode == "day":
        written = run_day(spark, landing, spec, CATALOG, args.date, run_id="local")
    else:
        written = run_backfill(spark, landing, spec, CATALOG, run_id="local")
    for table, rows in written.items():
        print(f"  {table:<28} {rows:>10,} rows")


if __name__ == "__main__":
    main()
