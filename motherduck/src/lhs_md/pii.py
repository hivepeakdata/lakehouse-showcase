"""`md pii`: the PII proof of phase 3 (design D5, D6; ADRs 0038, 0039), one line per read.

- lhs-motherduck, from MotherDuck and plain DuckDB: every silver table with a column the spec
  classes direct or sensitive, and every lhs_gold_pii table, must fail to open (IAM's explicit
  Deny); dim_user's emails must all be masked.
- IAM's policy simulator agrees for lhs-motherduck (explicitDeny on those tables and files).
- Athena as lhs-pii-reader (Lake Formation, pii=direct): emails readable raw, tax_id not; as
  lhs-finance (pii=direct and sensitive): both; lhs-pii-reader can't open silver (IAM).

The roles are assumed from the owner's Identity Center admin session (the lhs-motherduck
profile's source profile), as `md` already does for lhs-motherduck. The denied tables come from
the spec, never a hand-copied list.
"""

from __future__ import annotations

import re
import time
from pathlib import Path

import yaml

SPEC = Path(__file__).resolve().parents[3] / "simulator" / "config" / "platforms.yml"
PLATFORM = "expense_product"
RESTRICTED = ("direct", "sensitive")  # ADR 0038: masked in gold, raw only in lhs_gold_pii
PII_DB = "lhs_gold_pii"
MASKED_EMAIL = re.compile(r"^[^*@]\*\*\*@[^@]+$")


def denied_silver_tables(spec_path: Path = SPEC) -> list[str]:
    """Silver tables lhs-motherduck may not open: each spec table with a restricted column, its
    current table and its versions table."""
    spec = yaml.safe_load(spec_path.read_text())
    out = []
    for t in spec["platforms"][PLATFORM]["tables"]:
        if any(c.get("pii") in RESTRICTED for c in t["columns"]):
            out += [t["name"], f"{t['name']}_versions"]
    return out


def first_line(err: Exception | str) -> str:
    return str(err).strip().splitlines()[0][:300]


class RoleAthena:
    """Athena as one role, in that role's workgroup; returns rows or the failure reason."""

    def __init__(self, session, workgroup: str) -> None:
        self.client = session.client("athena")
        self.workgroup = workgroup

    def run(self, sql: str) -> tuple[list[list[str | None]] | None, str | None]:
        try:
            qid = self.client.start_query_execution(QueryString=sql, WorkGroup=self.workgroup)[
                "QueryExecutionId"
            ]
        except Exception as e:  # noqa: BLE001 - the error is the evidence
            return None, first_line(e)
        while True:
            q = self.client.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
            state = q["Status"]["State"]
            if state == "SUCCEEDED":
                break
            if state in ("FAILED", "CANCELLED"):
                return None, first_line(q["Status"].get("StateChangeReason", state))
            time.sleep(1)
        rows = self.client.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
        return [[d.get("VarCharValue") for d in r["Data"]] for r in rows[1:]], None


def assume(admin_session, account: str, role: str):
    import boto3

    creds = admin_session.client("sts").assume_role(
        RoleArn=f"arn:aws:iam::{account}:role/{role}", RoleSessionName="lhs-pii-proof"
    )["Credentials"]
    return boto3.Session(
        aws_access_key_id=creds["AccessKeyId"],
        aws_secret_access_key=creds["SecretAccessKey"],
        aws_session_token=creds["SessionToken"],
        region_name=admin_session.region_name,
    )


class Proof:
    def __init__(self) -> None:
        self.ok = True

    def expect(self, label: str, allowed: bool, error: str | None, detail: str = "") -> None:
        """One read: `allowed` is what must happen; `error` is what did (None: it worked)."""
        passed = (error is None) == allowed
        self.ok &= passed
        verdict = "OK  " if passed else "FAIL"
        what = "allowed" if error is None else f"denied: {error}"
        print(f"{verdict} {label}: {what}{(' ' + detail) if detail else ''}")


def duckdb_reads(proof: Proof, name: str, con, database: str, pii_tables: list[str]) -> None:
    targets = [("lhs_silver", t) for t in denied_silver_tables()]
    targets += [(PII_DB, t) for t in pii_tables]
    for schema, table in targets:
        try:
            con.execute(f'SELECT count(*) FROM {database}."{schema}"."{table}"').fetchone()
            err = None
        except Exception as e:  # noqa: BLE001
            err = first_line(e)
        proof.expect(f"{name} as lhs-motherduck reads {schema}.{table}", False, err)
    emails = [
        r[0]
        for r in con.execute(
            f"SELECT email FROM {database}.lhs_gold.dim_user "
            "WHERE NOT is_unknown_member AND email IS NOT NULL"
        ).fetchall()
    ]
    unmasked = [e for e in emails if not MASKED_EMAIL.match(e)]
    proof.expect(
        f"{name} as lhs-motherduck reads lhs_gold.dim_user.email",
        True,
        None if not unmasked else f"{len(unmasked)} unmasked",
        f"({len(emails)} emails, all masked, e.g. {', '.join(emails[:3])})",
    )
    if unmasked:
        proof.ok = False


def simulate(proof: Proof, admin_session, account: str, bucket: str) -> None:
    """IAM's policy simulator on lhs-motherduck's own policy: explicitDeny for every raw table."""
    iam = admin_session.client("iam")
    role = f"arn:aws:iam::{account}:role/lhs-motherduck"
    glue = f"arn:aws:glue:{admin_session.region_name}:{account}"
    silver = denied_silver_tables()
    # dbt-athena's scratch tables hold the same rows while a run is under way (slice 3 review):
    # `<t>__ha`/`<t>__bkp` while a table is replaced, `<t>_versions__dbt_tmp` during a merge,
    # the last with its own S3 prefix.
    scratch = [f"{t}__ha" for t in silver if not t.endswith("_versions")]
    scratch += [f"{t}__dbt_tmp" for t in silver if t.endswith("_versions")]
    cases = [(f"{glue}:table/lhs_silver/{t}", "glue:GetTable") for t in silver + scratch]
    cases += [(f"{glue}:table/{PII_DB}/dim_user_pii", "glue:GetTable")]
    cases += [
        (f"arn:aws:s3:::{bucket}/warehouse/lhs_silver/{t}/x/data/f.parquet", "s3:GetObject")
        for t in silver + scratch
    ]
    cases += [
        (f"arn:aws:s3:::{bucket}/warehouse/{PII_DB}/dim_user_pii/x/f.parquet", "s3:GetObject")
    ]
    # the controls: allowed
    cases += [(f"{glue}:table/lhs_gold/dim_user", "glue:GetTable")]
    cases += [(f"arn:aws:s3:::{bucket}/warehouse/lhs_gold/dim_user/x/f.parquet", "s3:GetObject")]
    for resource, action in cases:
        # The simulator includes the organization's SCPs; the member account's region SCP
        # denies everything unless the request names a region, so the context gives it one.
        r = iam.simulate_principal_policy(
            PolicySourceArn=role,
            ActionNames=[action],
            ResourceArns=[resource],
            ContextEntries=[
                {
                    "ContextKeyName": "aws:RequestedRegion",
                    "ContextKeyValues": [admin_session.region_name],
                    "ContextKeyType": "string",
                }
            ],
        )["EvaluationResults"][0]
        decision = r["EvalDecision"]
        want = "allowed" if "lhs_gold/dim_user" in resource else "explicitDeny"
        passed = decision == want
        proof.ok &= passed
        print(
            f"{'OK  ' if passed else 'FAIL'} simulate lhs-motherduck {action} {resource}: {decision}"
        )


def athena_reads(proof: Proof, admin_session, account: str) -> None:
    reader = RoleAthena(assume(admin_session, account, "lhs-pii-reader"), "lhs-pii-reader")
    finance = RoleAthena(assume(admin_session, account, "lhs-finance"), "lhs-finance")
    email_sql = f"SELECT email FROM {PII_DB}.dim_user_pii WHERE email IS NOT NULL LIMIT 3"
    tax_sql = f"SELECT tax_id FROM {PII_DB}.dim_business_entity_pii LIMIT 3"
    key_sql = f"SELECT count(business_entity_key) FROM {PII_DB}.dim_business_entity_pii"
    for label, athena in (("lhs-pii-reader", reader), ("lhs-finance", finance)):
        rows, err = athena.run(email_sql)
        raw = rows is not None and all("***" not in r[0] for r in rows)
        proof.expect(
            f"athena as {label} reads {PII_DB}.dim_user_pii.email",
            True,
            err if rows is None or raw else "emails are masked",
            f"(raw, e.g. {rows[0][0]})" if rows else "",
        )
        rows, err = athena.run(tax_sql)
        proof.expect(
            f"athena as {label} reads {PII_DB}.dim_business_entity_pii.tax_id",
            label == "lhs-finance",
            err,
            f"(e.g. {rows[0][0]})" if rows else "",
        )
    rows, err = reader.run(key_sql)
    proof.expect(
        f"athena as lhs-pii-reader reads {PII_DB}.dim_business_entity_pii.business_entity_key",
        True,
        err,
        f"({rows[0][0]} keys)" if rows else "",
    )
    rows, err = reader.run("SELECT count(*) FROM lhs_silver.users")
    proof.expect("athena as lhs-pii-reader reads lhs_silver.users", False, err)


def run(admin_session, account: str, bucket: str, engines: dict, database: str) -> bool:
    """engines: name -> function returning a DuckDB connection with `database` attached."""
    from lhs_md.check import Athena

    pii_tables = [
        r[0]
        for r in Athena(admin_session.region_name).query(
            f"SELECT table_name FROM information_schema.tables WHERE table_schema = '{PII_DB}'"
        )
    ]
    print(f"lhs_gold_pii tables (listed as lhs-dbt): {', '.join(sorted(pii_tables))}")
    proof = Proof()
    for name, connect in engines.items():
        duckdb_reads(proof, name, connect(), database, sorted(pii_tables))
    simulate(proof, admin_session, account, bucket)
    athena_reads(proof, admin_session, account)
    print("pii proof passed" if proof.ok else "pii proof FAILED")
    return proof.ok
