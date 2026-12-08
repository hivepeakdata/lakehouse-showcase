"""The metrics (phase 4 D2, ADR 0043), without AWS: dbt parses and validates the semantic models,
the catalog lists every metric for the agent, and every metric has an independent check."""

from __future__ import annotations

import os
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import check_metrics  # noqa: E402
import metrics_catalog  # noqa: E402

EXPECTED = {
    "spend",
    "purchases",
    "refunds",
    "refund_rate",
    "transaction_count",
    "average_ticket",
    "budget_spend",
    "budget_amount",
    "budget_utilization",
    "active_cards",
}


@pytest.fixture(scope="module")
def metrics(tmp_path_factory: pytest.TempPathFactory) -> list[dict]:
    """`dbt parse` (no connection; it runs MetricFlow's semantic validation) into a temp dir."""
    target = tmp_path_factory.mktemp("target")
    env = {**os.environ, "LHS_ACCOUNT_ID": "000000000000", "DBT_SEND_ANONYMOUS_USAGE_STATS": "0"}
    proc = subprocess.run(
        [
            str(Path(sys.executable).parent / "dbt"),
            "parse",
            "--quiet",
            "--no-partial-parse",
            "--target-path",
            str(target),
        ],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    return metrics_catalog.load_metrics(target / "semantic_manifest.json")


def test_list_metrics(metrics: list[dict]) -> None:
    assert {m["name"] for m in metrics} == EXPECTED
    for m in metrics:
        assert m["label"] and len(m["description"]) > 20, m["name"]
        assert m["model"].startswith(("fct_", "dim_", "mart_")), m["name"]
        assert m["dimensions"][0] == "metric_time"
        assert all(meas["expr"] and meas["agg"] for meas in m["measures"])


def test_ratios_name_their_parts(metrics: list[dict]) -> None:
    formulas = {m["name"]: m.get("formula") for m in metrics}
    assert formulas["refund_rate"] == "refunds / purchases"
    assert formulas["average_ticket"] == "purchases / transaction_count"
    assert formulas["budget_utilization"] == "budget_spend / budget_amount"


def test_no_pii_dimension(metrics: list[dict]) -> None:
    """Masked or not, dim_user's columns are no metric's dimension (ADR 0038)."""
    dims = {d for m in metrics for d in m["dimensions"]}
    assert not any(d.startswith("user__") or "email" in d or "name" in d for d in dims)


def test_every_metric_has_a_check(metrics: list[dict]) -> None:
    checks = {p.stem: p.read_text() for p in check_metrics.CHECKS.glob("*.sql")}
    assert set(checks) == EXPECTED
    for m in metrics:
        group_by = check_metrics.check_group_by(checks[m["name"]])
        base = group_by.split("__")[0] if group_by.startswith("metric_time") else group_by
        assert base in m["dimensions"], (m["name"], group_by)
        # independent: a check never reads the semantic layer
        assert "semantic" not in checks[m["name"]]


def test_compare() -> None:
    compare = check_metrics.compare
    assert compare("m", {"a": "10.004"}, {"a": Decimal("10.00")}) == []
    assert compare("m", {"a": "10.01"}, {"a": Decimal("10.00")}) != []
    assert compare("m", {"a": "0.1234567890123"}, {"a": 0.1234567890124}) == []
    assert compare("m", {"a": "0.1235"}, {"a": 0.1234}) != []
    # MetricFlow keeps the unknown member's group, at zero
    assert compare("m", {"a": "3", "unknown": "0"}, {"a": 3}) == []
    assert compare("m", {"a": "3"}, {"a": 3, "b": 1}) != []
