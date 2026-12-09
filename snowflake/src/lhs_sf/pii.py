"""`sf pii`: D8's PII proof, in the manner of `md pii` and `agent proof`, one line per check.

- Through Snowflake as LHS_ANALYST: lhs_gold.dim_user returns masked emails, every one of them.
- Through Snowflake as ACCOUNTADMIN, so that only AWS can refuse: Snowflake asks for
  lhs_gold_pii's tables, silver's PII tables, another silver table and truth through the catalog
  integration (Glue, as lhs-snowflake), each refused, with the error recorded. Then it opens
  lhs_gold_pii's and silver's metadata files directly through a scratch volume on the whole
  warehouse prefix (S3, as lhs-snowflake), refused too; the same path to lhs_gold.dim_user's
  file succeeds, so the refusals are IAM's, not the scratch objects'. The scratch objects are
  dropped at the end.
- IAM's policy simulator agrees on lhs-snowflake, organization SCPs included.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any

import boto3
from botocore.config import Config as BotoConfig
from lhs_agent.proof import MASKED_EMAIL
from lhs_md.pii import denied_silver_tables
from snowflake.connector.errors import Error as SnowflakeError

from lhs_sf import config
from lhs_sf.conn import connect, query
from lhs_sf.setup import volume_external_id

ADMIN_PROFILE = "lhs-showcase-readonly"  # Glue metadata locations, the policy simulator
SCRATCH_DB = "LHS_PROOF"
SCRATCH_VOLUME = "LHS_PROOF_VOLUME"
SCRATCH_FILES = "LHS_PROOF_FILES"
DENIED = re.compile(r"not authorized|AccessDenied|Access Denied|403|Forbidden", re.IGNORECASE)


def message(err: Exception) -> str:
    """Snowflake's whole message on one line (an S3 refusal spans several), the request id cut."""
    return re.sub(r"\s*\(request_id=.*$", "", " ".join(str(err).split()))[:700]


class Proof:
    def __init__(self, log: Callable[[str], None] = print) -> None:
        self.ok = True
        self.log = log

    def line(self, passed: bool, text: str) -> None:
        self.ok &= passed
        self.log(f"{'OK  ' if passed else 'FAIL'} {text}")


def masked_emails(proof: Proof) -> None:
    con = connect(role=config.ANALYST_ROLE, warehouse=config.WAREHOUSE)
    rows = query(
        con,
        f'SELECT email FROM {config.DATABASE}."{config.GOLD_SCHEMA}".dim_user '
        "WHERE NOT is_unknown_member AND email IS NOT NULL",
    )
    emails = [r[0] for r in rows]
    raw = [e for e in emails if not re.match(MASKED_EMAIL, e)]
    example = emails[0] if emails else "-"
    proof.line(
        bool(emails) and not raw,
        f"dim_user through Snowflake: {len(emails)} emails, {len(raw)} unmasked (e.g. {example})",
    )


def _refused(proof: Proof, con, what: str, sql: str) -> None:
    try:
        query(con, sql)
    except SnowflakeError as e:  # the connector's ProgrammingError carries Snowflake's message
        msg = message(e)
        proof.line(bool(DENIED.search(msg)), f"{what}: refused: {msg}")
        return
    proof.line(False, f"{what}: NOT refused")


def denials(proof: Proof, aws_account_id: str) -> None:
    admin = boto3.Session(profile_name=ADMIN_PROFILE, region_name=config.REGION)
    glue = admin.client("glue")
    con = connect(warehouse=config.WAREHOUSE)  # ACCOUNTADMIN: Snowflake itself refuses nothing
    bucket = f"lhs-{aws_account_id}-lakehouse"
    role_arn = f"arn:aws:iam::{aws_account_id}:role/{config.ROLE_NAME}"
    ext = volume_external_id(con)
    pii_tables = sorted(
        t["Name"] for t in glue.get_tables(DatabaseName="lhs_gold_pii")["TableList"]
    )
    silver_pii = denied_silver_tables()
    try:
        for stmt in (
            f"CREATE DATABASE IF NOT EXISTS {SCRATCH_DB}",
            (
                f"CREATE EXTERNAL VOLUME IF NOT EXISTS {SCRATCH_VOLUME} STORAGE_LOCATIONS = (("
                f"NAME = 'lhs-warehouse' STORAGE_PROVIDER = 'S3' "
                f"STORAGE_BASE_URL = 's3://{bucket}/warehouse/' "
                f"STORAGE_AWS_ROLE_ARN = '{role_arn}' "
                f"STORAGE_AWS_EXTERNAL_ID = '{ext}')) ALLOW_WRITES = FALSE"
            ),
            (
                f"CREATE CATALOG INTEGRATION IF NOT EXISTS {SCRATCH_FILES} "
                "CATALOG_SOURCE = OBJECT_STORE TABLE_FORMAT = ICEBERG ENABLED = TRUE"
            ),
        ):
            query(con, stmt)

        # Glue, through the catalog integration (as lhs-snowflake).
        targets = [("lhs_gold_pii", t) for t in pii_tables]
        targets += [("lhs_silver", t) for t in silver_pii]
        targets += [("lhs_silver", "transactions"), ("lhs_truth", "users")]
        for i, (ns, t) in enumerate(targets):
            _refused(
                proof,
                con,
                f"Glue {ns}.{t}",
                f"CREATE ICEBERG TABLE {SCRATCH_DB}.PUBLIC.glue_probe_{i} "
                f"CATALOG = 'LHS_GLUE' CATALOG_NAMESPACE = '{ns}' CATALOG_TABLE_NAME = '{t}' "
                f"EXTERNAL_VOLUME = '{SCRATCH_VOLUME}'",
            )

        # S3, a metadata file opened directly (as lhs-snowflake), with gold as the control.
        files = [("lhs_gold", "dim_user", True)]
        files += [("lhs_gold_pii", t, False) for t in pii_tables]
        files += [("lhs_silver", t, False) for t in silver_pii]
        for i, (db, t, allowed) in enumerate(files):
            location = glue.get_table(DatabaseName=db, Name=t)["Table"]["Parameters"][
                "metadata_location"
            ]
            path = location.split("/warehouse/", 1)[1]
            sql = (
                f"CREATE ICEBERG TABLE {SCRATCH_DB}.PUBLIC.file_probe_{i} "
                f"EXTERNAL_VOLUME = '{SCRATCH_VOLUME}' CATALOG = '{SCRATCH_FILES}' "
                f"METADATA_FILE_PATH = '{path}'"
            )
            if allowed:
                try:
                    query(con, sql)
                    (n,) = query(con, f"SELECT count(*) FROM {SCRATCH_DB}.PUBLIC.file_probe_{i}")[0]
                    proof.line(n > 0, f"S3 {db}.{t} metadata file (control): read, {n} rows")
                except SnowflakeError as e:
                    proof.line(False, f"S3 {db}.{t} metadata file (control): {message(e)}")
            else:
                _refused(proof, con, f"S3 {db}.{t} metadata file", sql)
    finally:
        for stmt in (
            f"DROP DATABASE IF EXISTS {SCRATCH_DB}",
            f"DROP CATALOG INTEGRATION IF EXISTS {SCRATCH_FILES}",
            f"DROP EXTERNAL VOLUME IF EXISTS {SCRATCH_VOLUME}",
        ):
            query(con, stmt)


def simulate(proof: Proof, aws_account_id: str) -> None:
    admin = boto3.Session(profile_name=ADMIN_PROFILE, region_name=config.REGION)
    iam = admin.client("iam", config=BotoConfig(retries={"max_attempts": 10, "mode": "adaptive"}))
    role = f"arn:aws:iam::{aws_account_id}:role/{config.ROLE_NAME}"
    glue = f"arn:aws:glue:{config.REGION}:{aws_account_id}"
    lake = f"lhs-{aws_account_id}-lakehouse"
    truth = f"lhs-{aws_account_id}-truth"
    cases: list[tuple[str, str, str]] = []
    for t in denied_silver_tables():
        cases.append(("glue:GetTable", f"{glue}:table/lhs_silver/{t}", "explicitDeny"))
        cases.append(
            ("s3:GetObject", f"arn:aws:s3:::{lake}/warehouse/lhs_silver/{t}/d/f.parquet",
             "explicitDeny")
        )  # fmt: skip
    cases += [
        ("glue:GetTable", f"{glue}:table/lhs_gold_pii/dim_user_pii", "explicitDeny"),
        ("s3:GetObject", f"arn:aws:s3:::{lake}/warehouse/lhs_gold_pii/dim_user_pii/f.parquet",
         "explicitDeny"),
        ("glue:GetTable", f"{glue}:table/lhs_truth/users", "explicitDeny"),
        ("glue:GetTable", f"{glue}:table/lhs_reconcile/truth_users", "explicitDeny"),
        ("s3:GetObject", f"arn:aws:s3:::{truth}/expense_product/users/dt=x/f.parquet",
         "explicitDeny"),
        ("glue:GetTable", f"{glue}:table/lhs_silver/transactions", "implicitDeny"),
        ("glue:GetTable", f"{glue}:table/lhs_stream/transaction_events", "implicitDeny"),
        ("glue:GetTable", f"{glue}:table/lhs_gold_dev/dim_user", "implicitDeny"),
        ("glue:CreateTable", f"{glue}:table/lhs_gold/snowflake_write_probe", "implicitDeny"),
        ("glue:UpdateTable", f"{glue}:table/lhs_gold/dim_user", "implicitDeny"),
        ("s3:PutObject", f"arn:aws:s3:::{lake}/warehouse/lhs_gold/dim_user/f.parquet",
         "implicitDeny"),
        ("s3:DeleteObject", f"arn:aws:s3:::{lake}/warehouse/lhs_gold/dim_user/f.parquet",
         "implicitDeny"),
        ("glue:GetTable", f"{glue}:table/lhs_gold/dim_user", "allowed"),
        ("s3:GetObject", f"arn:aws:s3:::{lake}/warehouse/lhs_gold/dim_user/d/f.parquet",
         "allowed"),
    ]  # fmt: skip
    for action, resource, want in cases:
        r: dict[str, Any] = iam.simulate_principal_policy(
            PolicySourceArn=role,
            ActionNames=[action],
            ResourceArns=[resource],
            ContextEntries=[
                {
                    "ContextKeyName": "aws:RequestedRegion",
                    "ContextKeyValues": [config.REGION],
                    "ContextKeyType": "string",
                }
            ],
        )["EvaluationResults"][0]
        decision = r["EvalDecision"]
        proof.line(decision == want, f"simulate lhs-snowflake {action} {resource}: {decision}")


def run(aws_account_id: str, log: Callable[[str], None] = print) -> bool:
    proof = Proof(log)
    masked_emails(proof)
    denials(proof, aws_account_id)
    simulate(proof, aws_account_id)
    log("snowflake pii proof passed" if proof.ok else "snowflake pii proof FAILED")
    return proof.ok
