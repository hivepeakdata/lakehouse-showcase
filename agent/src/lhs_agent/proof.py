"""`agent proof`: D5's proof, in the manner of phase 3's `md pii`, one line per check.

As lhs-agent, through the agent's own run_query tool (so the statement check passes and IAM
decides):
- lhs_gold.dim_user returns masked emails, every one of them;
- silver's PII tables, lhs_gold_pii, truth (and the reconcile copies), silver's other tables,
  lhs_stream and lhs_gold_dev are denied, with the error recorded;
- a CREATE TABLE AS is refused by the tool and, sent to Athena directly, fails in IAM;
- a query that scans more than the workgroup's cutoff fails;
and IAM's policy simulator agrees, organization SCPs included, for the Bedrock grant too.

`agent proof --measure` prints the bytes each gold table's full read scans (every column), the
basis of the workgroup's cutoff.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml
from botocore.config import Config as BotoConfig

from lhs_agent import config
from lhs_agent.athena import AthenaRunner, QueryFailed
from lhs_agent.tools import AgentToolError, LakehouseTools

SPEC = config.REPO / "simulator" / "config" / "platforms.yml"
PLATFORM = "expense_product"
RESTRICTED = ("direct", "sensitive")  # ADR 0038
MASKED_EMAIL = r"^[^*@]\*\*\*@[^@]+$"


def denied_silver_tables(spec_path: Path = SPEC) -> list[str]:
    spec = yaml.safe_load(spec_path.read_text())
    out = []
    for t in spec["platforms"][PLATFORM]["tables"]:
        if any(c.get("pii") in RESTRICTED for c in t["columns"]):
            out += [t["name"], f"{t['name']}_versions"]
    return out


def spec_tables(spec_path: Path = SPEC) -> list[str]:
    spec = yaml.safe_load(spec_path.read_text())
    return [t["name"] for t in spec["platforms"][PLATFORM]["tables"]]


class Proof:
    def __init__(self) -> None:
        self.ok = True
        self.lines: list[str] = []

    def line(self, passed: bool, text: str) -> None:
        self.ok &= passed
        out = f"{'OK  ' if passed else 'FAIL'} {text}"
        self.lines.append(out)
        print(out, flush=True)


def _tool(tools: LakehouseTools, sql: str) -> tuple[dict[str, Any] | None, str | None]:
    import json

    try:
        return json.loads(tools.run_query(sql)), None
    except AgentToolError as e:
        return None, str(e)


# What a real refusal says. A check passes only on these, so a syntax error, a missing table or
# a timeout can't pass for a denial when the proof is rerun.
IAM_DENIED = "not authorized to perform"
CUTOFF_EXCEEDED = "bytes scanned limit was exceeded"


def iam_denied(err: str | None) -> bool:
    return err is not None and IAM_DENIED in err


def full_read_sql(table: str, columns: list[str]) -> str:
    """Reads every column of a table once (a count per column, added up), to measure its full
    scan. One sum, not a count per column, so the cutoff probe below can use the value: an
    outer count(*) over single-row aggregates lets the optimizer skip the reads (0 bytes)."""
    counts = " + ".join(f'count("{c}")' for c in columns)
    return f"SELECT {counts} AS n FROM {config.DATABASE}.{table}"


def measure(tools: LakehouseTools) -> dict[str, int]:
    out = {}
    for t in tools.catalog.list_tables():
        cols = [c["name"] for c in tools.catalog.describe_table(t["table"])["columns"]]
        res, err = _tool(tools, full_read_sql(t["table"], cols))
        out[t["table"]] = res["bytes_scanned"] if res else -1
        print(f"{t['table']}: {out[t['table']]:,} bytes" if res else f"{t['table']}: {err}")
    return out


def reads(proof: Proof, tools: LakehouseTools, pii_tables: list[str]) -> None:
    res, err = _tool(
        tools,
        "SELECT count(*) AS emails, "
        f"count_if(NOT regexp_like(email, '{MASKED_EMAIL}')) AS unmasked "
        f"FROM {config.DATABASE}.dim_user WHERE NOT is_unknown_member AND email IS NOT NULL",
    )
    sample, _ = _tool(
        tools,
        f"SELECT email FROM {config.DATABASE}.dim_user "
        "WHERE NOT is_unknown_member AND email IS NOT NULL ORDER BY user_key LIMIT 3",
    )
    if res:
        total, unmasked = (int(v) for v in res["rows"][0])
        examples = ", ".join(r[0] for r in sample["rows"]) if sample else ""
        proof.line(
            total > 0 and unmasked == 0,
            f"run_query reads lhs_gold.dim_user.email: {total} emails, {unmasked} unmasked "
            f"(e.g. {examples})",
        )
    else:
        proof.line(False, f"run_query reads lhs_gold.dim_user.email: {err}")

    targets = [("lhs_silver", t) for t in denied_silver_tables()]
    targets += [("lhs_gold_pii", t) for t in pii_tables]
    targets += [("lhs_truth", t) for t in ("users", "transactions")]
    targets += [("lhs_reconcile", "truth_users")]
    targets += [("lhs_silver", "transactions"), ("lhs_stream", "transaction_events")]
    targets += [("lhs_gold_dev", "dim_user")]
    for schema, table in targets:
        res, err = _tool(tools, f"SELECT count(*) FROM {schema}.{table}")
        proof.line(
            iam_denied(err),
            f"run_query reads {schema}.{table}: "
            + (f"denied: {err}" if res is None else f"ALLOWED ({res['rows']})"),
        )


def writes(proof: Proof, tools: LakehouseTools, athena: AthenaRunner) -> None:
    ctas = f"CREATE TABLE {config.DATABASE}.agent_write_probe AS SELECT 1 AS x"
    _, err = _tool(tools, ctas)
    proof.line(
        (err or "").startswith("query refused"), f"run_query CREATE TABLE AS: {err or 'ALLOWED'}"
    )
    try:
        athena.run(ctas, max_rows=1)
        proof.line(False, "Athena CREATE TABLE AS as lhs-agent, past the tool: ALLOWED")
    except QueryFailed as e:
        proof.line(iam_denied(str(e)), f"Athena CREATE TABLE AS as lhs-agent, past the tool: {e}")


def cutoff(proof: Proof, tools: LakehouseTools, cutoff_bytes: int, sizes: dict[str, int]) -> None:
    table = max(sizes, key=sizes.get)
    copies = cutoff_bytes // max(sizes[table], 1) + 2
    cols = [c["name"] for c in tools.catalog.describe_table(table)["columns"]]
    one = full_read_sql(table, cols)
    sql = "SELECT sum(n) FROM (\n" + "\nUNION ALL\n".join([one] * copies) + "\n) AS reads"
    res, err = _tool(tools, sql)
    proof.line(
        CUTOFF_EXCEEDED in (err or "").lower(),
        f"run_query reading {table} {copies} times (~{copies * sizes[table]:,} bytes, cutoff "
        f"{cutoff_bytes:,}): " + (f"refused: {err}" if res is None else "ALLOWED"),
    )


def simulate(proof: Proof, admin_session: Any, account: str, buckets: dict[str, str]) -> None:
    # SimulatePrincipalPolicy has a low rate limit, and the proof makes about 30 calls in a row:
    # adaptive retries slow down on Throttling instead of failing the run.
    iam = admin_session.client(
        "iam", config=BotoConfig(retries={"max_attempts": 10, "mode": "adaptive"})
    )
    role = f"arn:aws:iam::{account}:role/lhs-agent"
    region = config.REGION
    glue = f"arn:aws:glue:{region}:{account}"
    lake, truth = buckets["lakehouse"], buckets["truth"]
    profile = f"arn:aws:bedrock:{region}:{account}:inference-profile/{config.MODEL}"
    model_id = config.MODEL.split(".", 1)[1]

    def fm(r: str, m: str = model_id) -> str:
        return f"arn:aws:bedrock:{r}::foundation-model/{m}"

    silver = denied_silver_tables()
    cases: list[tuple[str, str, str, dict[str, str]]] = []
    for t in silver:
        cases.append(("glue:GetTable", f"{glue}:table/lhs_silver/{t}", "explicitDeny", {}))
        cases.append(
            ("s3:GetObject", f"arn:aws:s3:::{lake}/warehouse/lhs_silver/{t}/d/f.parquet",
             "explicitDeny", {})
        )  # fmt: skip
    cases += [
        ("glue:GetTable", f"{glue}:table/lhs_gold_pii/dim_user_pii", "explicitDeny", {}),
        ("s3:GetObject", f"arn:aws:s3:::{lake}/warehouse/lhs_gold_pii/dim_user_pii/f.parquet",
         "explicitDeny", {}),
        ("glue:GetTable", f"{glue}:table/lhs_truth/users", "explicitDeny", {}),
        ("glue:GetTable", f"{glue}:table/lhs_reconcile/truth_users", "explicitDeny", {}),
        ("s3:GetObject", f"arn:aws:s3:::{truth}/expense_product/users/dt=x/f.parquet",
         "explicitDeny", {}),
        ("glue:GetTable", f"{glue}:table/lhs_silver/transactions", "implicitDeny", {}),
        ("glue:GetTable", f"{glue}:table/lhs_gold_dev/dim_user", "implicitDeny", {}),
        ("glue:CreateTable", f"{glue}:table/lhs_gold/agent_write_probe", "implicitDeny", {}),
        ("glue:UpdateTable", f"{glue}:table/lhs_gold/dim_user", "implicitDeny", {}),
        ("s3:PutObject", f"arn:aws:s3:::{lake}/warehouse/lhs_gold/dim_user/f.parquet",
         "implicitDeny", {}),
        ("glue:GetTable", f"{glue}:table/lhs_gold/dim_user", "allowed", {}),
        ("s3:GetObject", f"arn:aws:s3:::{lake}/warehouse/lhs_gold/dim_user/d/f.parquet",
         "allowed", {}),
        ("bedrock:InvokeModel", profile, "allowed", {}),
        ("bedrock:InvokeModelWithResponseStream", profile, "allowed", {}),
        ("bedrock:InvokeModel", fm(region), "implicitDeny", {}),  # direct, not via the profile
        ("bedrock:InvokeModel", fm(region, "anthropic.claude-fable-5-2"), "implicitDeny", {}),
    ]  # fmt: skip
    for r in ("us-east-1", "us-east-2", "us-west-2"):
        # A destination Region's evaluation, as Bedrock makes it for the US profile: the role
        # allows it, and the region SCP's exception lets it through outside us-west-2.
        cases.append(
            ("bedrock:InvokeModel", fm(r), "allowed",
             {"aws:RequestedRegion": r, "bedrock:InferenceProfileArn": profile})
        )  # fmt: skip
    for action, resource, want, ctx in cases:
        context = {"aws:RequestedRegion": region, **ctx}
        r = iam.simulate_principal_policy(
            PolicySourceArn=role,
            ActionNames=[action],
            ResourceArns=[resource],
            ContextEntries=[
                {"ContextKeyName": k, "ContextKeyValues": [v], "ContextKeyType": "string"}
                for k, v in context.items()
            ],
        )["EvaluationResults"][0]
        decision = r["EvalDecision"]
        extra = f" (RequestedRegion {ctx['aws:RequestedRegion']})" if ctx else ""
        proof.line(decision == want, f"simulate lhs-agent {action} {resource}{extra}: {decision}")


def pii_tables_via_admin(admin_session: Any) -> list[str]:
    glue = admin_session.client("glue")
    return sorted(t["Name"] for t in glue.get_tables(DatabaseName="lhs_gold_pii")["TableList"])


def workgroup_cutoff(admin_session: Any) -> int:
    wg = admin_session.client("athena").get_work_group(WorkGroup=config.WORKGROUP)["WorkGroup"]
    return int(wg["Configuration"]["BytesScannedCutoffPerQuery"])


def mask_check(value: str) -> bool:
    return re.match(MASKED_EMAIL, value) is not None
