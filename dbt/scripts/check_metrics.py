"""Check every metric against a query written without MetricFlow (phase 4 D2, ADR 0043).

For each metric in models/semantic/_metrics.yml there is metric_checks/<metric>.sql: an
independent query (from the marts, silver or fct_transactions, but never through the semantic
layer) whose first line names the group-by, e.g. `-- group_by: metric_time__month`. This script
runs the metric through MetricFlow (`mf query`, which compiles to Athena SQL and runs it under
the dbt profile) and the check through `dbt show`, then compares them row by row: the same
groups, money to the cent, counts exactly, ratios to a relative 1e-9. A group that only one side
has passes only if its value there is 0 or null (MetricFlow keeps the unknown member's group).

Needs AWS (AWS_PROFILE=lhs-dbt, LHS_ACCOUNT_ID) and reads the profile's default target, dev:

    uv run python scripts/check_metrics.py            # every metric
    uv run python scripts/check_metrics.py spend      # some
    uv run python scripts/check_metrics.py --state <dir of a prod manifest.json>
"""

from __future__ import annotations

import argparse
import csv
import math
import re
import subprocess
import sys
import tempfile
from decimal import Decimal, InvalidOperation
from pathlib import Path

from dbt.cli.main import dbtRunner

ROOT = Path(__file__).resolve().parents[1]
CHECKS = ROOT / "metric_checks"
GROUP_BY = re.compile(r"^--\s*group_by:\s*(\S+)")
REL_TOL = 1e-9


def check_group_by(sql: str) -> str:
    match = GROUP_BY.match(sql)
    if not match:
        raise ValueError("a check's first line must be `-- group_by: <dimension>`")
    return match.group(1)


def _key(value: object) -> str:
    """Group keys as text; MetricFlow returns months as timestamps, checks may return dates."""
    text = "" if value is None else str(value)
    return text[:10] if re.match(r"\d{4}-\d{2}-\d{2}", text) else text


def _number(value: object) -> Decimal | float | None:
    if value is None or value == "":
        return None
    if isinstance(value, float):
        return value
    try:
        return Decimal(str(value))
    except InvalidOperation:
        return float(value)  # type: ignore[arg-type]


def values_equal(a: Decimal | float | None, b: Decimal | float | None) -> bool:
    if a is None or b is None:
        return (a or 0) == (b or 0)
    if isinstance(a, float) or isinstance(b, float):
        return math.isclose(float(a), float(b), rel_tol=REL_TOL, abs_tol=1e-12)
    return a.quantize(Decimal("0.01")) == b.quantize(Decimal("0.01"))


def compare(metric: str, mf: dict[str, object], check: dict[str, object]) -> list[str]:
    """The groups whose values differ, as messages; empty when the metric passes."""
    problems = []
    for key in sorted(set(mf) | set(check)):
        a, b = _number(mf.get(key)), _number(check.get(key))
        if not values_equal(a, b):
            problems.append(f"{metric}[{key or 'null'}]: metricflow {a} != check {b}")
    return problems


def run_metricflow(metric: str, group_by: str) -> dict[str, object]:
    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp) / "mf.csv"
        cmd = [
            str(Path(sys.executable).parent / "mf"),
            "query",
            "--metrics",
            metric,
            "--group-by",
            group_by,
            "--csv",
            str(out),
        ]
        proc = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
        if proc.returncode != 0 or not out.exists():
            raise RuntimeError(f"mf query failed for {metric}:\n{proc.stdout}\n{proc.stderr}")
        with out.open() as f:
            return {_key(r[group_by]): r[metric] for r in csv.DictReader(f)}


def run_check(sql: str, metric: str, group_by: str, state: Path | None = None) -> dict[str, object]:
    defer = ["--defer", "--state", str(state)] if state else []
    cmd = ["--log-level", "none", "show", "--inline", sql, "--limit", "-1", *defer]
    result = dbtRunner().invoke(cmd)
    if not result.success:
        raise RuntimeError(f"dbt show failed for {metric}: {result.exception}")
    table = result.result.results[0].agate_table
    return {_key(row[group_by]): row[metric] for row in table.rows}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("metrics", nargs="*", help="metric names (default: every check)")
    parser.add_argument(
        "--state",
        type=Path,
        help="a prod manifest's directory: checks read tables missing on dev (silver, when only "
        "gold was built there) from prod, as `dbt build --defer` does",
    )
    args = parser.parse_args()
    names = args.metrics or sorted(p.stem for p in CHECKS.glob("*.sql"))

    # mf reads target/semantic_manifest.json, so write it from the current YAML first.
    if not dbtRunner().invoke(["parse", "--quiet"]).success:
        raise RuntimeError("dbt parse failed")

    failed = False
    for metric in names:
        sql = (CHECKS / f"{metric}.sql").read_text()
        group_by = check_group_by(sql)
        mf, check = run_metricflow(metric, group_by), run_check(sql, metric, group_by, args.state)
        problems = compare(metric, mf, check)
        status = "FAIL" if problems else "pass"
        print(f"{status}  {metric} by {group_by}: {len(mf)} groups (check: {len(check)})")
        for p in problems[:10]:
            print(f"      {p}")
        failed |= bool(problems) or not mf
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
