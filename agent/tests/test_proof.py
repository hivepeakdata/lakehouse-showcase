"""D5's proof passes a check only on a real refusal, never on an unrelated failure."""

import pytest

from lhs_agent import proof
from lhs_agent.athena import AthenaRunner

DENIED = (
    "Insufficient permissions to execute the query. User: arn:aws:sts::1:assumed-role/lhs-agent/x"
    " is not authorized to perform: glue:CreateTable on resource: arn:aws:glue:us-west-2:1:catalog"
)


@pytest.mark.parametrize(
    ("err", "want"),
    [
        (DENIED, True),
        (
            "TABLE_NOT_FOUND: line 1:22: Table 'awsdatacatalog.lhs_silver.users' does not exist",
            False,
        ),
        ("query timed out after 120 s and was stopped", False),
        (None, False),
    ],
)
def test_iam_denied(err, want) -> None:
    assert proof.iam_denied(err) is want


def _writes(make_tools, athena, reason: str) -> proof.Proof:
    athena.fail["CREATE TABLE"] = reason
    p = proof.Proof()
    proof.writes(p, make_tools(), AthenaRunner(athena, sleep=lambda s: None))
    return p


def test_ctas_passes_on_iam_denial(make_tools, athena) -> None:
    assert _writes(make_tools, athena, DENIED).ok


def test_ctas_fails_on_another_error(make_tools, athena) -> None:
    assert not _writes(make_tools, athena, "Table already exists: agent_write_probe").ok


def _reads(make_tools, athena, reason: str) -> proof.Proof:
    athena.rows = [["3", "0"]]  # dim_user: 3 emails, 0 unmasked
    for schema in ("lhs_silver.", "lhs_gold_pii.", "lhs_truth.", "lhs_reconcile.", "lhs_stream.",
                   "lhs_gold_dev."):  # fmt: skip
        athena.fail[schema] = reason
    p = proof.Proof()
    proof.reads(p, make_tools(), ["dim_user_pii"])
    return p


def test_reads_pass_on_iam_denial(make_tools, athena) -> None:
    assert _reads(make_tools, athena, DENIED).ok


def test_reads_fail_when_a_table_is_only_missing(make_tools, athena) -> None:
    assert not _reads(make_tools, athena, "TABLE_NOT_FOUND: Table does not exist").ok


@pytest.mark.parametrize(
    ("reason", "want"),
    [
        ("Query exhausted resources at this scale factor; Bytes scanned limit was exceeded", True),
        ("Query exceeded local memory limit", False),
    ],
)
def test_cutoff_needs_the_cutoff_message(make_tools, athena, reason, want) -> None:
    athena.fail["UNION ALL"] = reason
    p = proof.Proof()
    proof.cutoff(p, make_tools(), 1000, {"dim_user": 400})
    assert p.ok is want
