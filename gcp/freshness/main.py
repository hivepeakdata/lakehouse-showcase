"""The cross-cloud freshness function (phase 5 slice 4, ADR 0055): Cloud Run functions' entry point.

Cloud Scheduler calls `check` every hour. It reads three clouds as one keyless identity, the
function's service account `lhs-freshness`, and holds no secret anywhere:

- **BigQuery** directly: Data Viewer on `lhs_gcp` and Job User (terraform/gcp/freshness.tf).
- **AWS** by federation: the service account's Google ID token (from the metadata server, for
  our audience) is exchanged by STS `AssumeRoleWithWebIdentity` for an hour of the role
  `lhs-freshness`, whose trust names this one account's unique id and which may only list
  `airflow/done/` in the ops bucket (terraform/lakehouse/freshness.tf).
- **Snowflake** by workload identity federation: the connector fetches the same kind of token
  (audience `snowflakecomputing.com`) and Snowflake's service user `LHS_FRESHNESS` accepts it
  because its `WORKLOAD_IDENTITY` names this account's unique id
  (snowflake/sql/40_freshness.sql).

It logs one structured line (`event = lhs_freshness`, `status` fresh | stale | error); a
log-based metric and an alert policy turn a stale or failed run into an email. Settings come
from environment variables that Terraform sets; nothing here is specific to one account.
"""

from __future__ import annotations

import json
import os
import sys
import urllib.parse
import urllib.request
from datetime import UTC, date, datetime, timedelta

import freshness as fr

METADATA_IDENTITY = (
    "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity"
)
LOCATION = "us-west1"


def env_settings(env: dict[str, str]) -> dict:
    until = env.get("SNOWFLAKE_UNTIL", "")
    return {
        "project": env["GCP_PROJECT"],
        "bq_table": env["BQ_TABLE"],
        "aws_role_arn": env["AWS_ROLE_ARN"],
        "aws_audience": env["AWS_AUDIENCE"],
        "aws_bucket": env["AWS_OPS_BUCKET"],
        "aws_region": env.get("AWS_REGION", "us-west-2"),
        "snowflake_account": env.get("SNOWFLAKE_ACCOUNT", ""),
        "snowflake_until": date.fromisoformat(until) if until else None,
        "exempt": {date.fromisoformat(d) for d in env.get("EXEMPT_DAYS", "").split(",") if d},
        "settle": timedelta(minutes=int(env.get("SETTLE_MINUTES", "30"))),
    }


# --- readers: each takes a client, so tests pass fakes -------------------------------------


def read_bigquery(bq, table: str) -> fr.Days:
    rows = bq.query(fr.BIGQUERY_SQL.format(table=table)).result()
    return fr.to_days((r["day"], r["messages"], r["newest"]) for r in rows)


def read_snowflake(con) -> fr.Days:
    with con.cursor() as cur:
        cur.execute(fr.SNOWFLAKE_SQL)
        return fr.to_days(cur.fetchall())


def read_aws(s3, bucket: str) -> date | None:
    keys = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=fr.DONE_PREFIX):
        keys += [o["Key"] for o in page.get("Contents", [])]
    return fr.newest_done(keys)


def read(name: str, fn) -> fr.Source:
    try:
        return fr.Source(name, data=fn())
    except Exception as e:  # any failure to read is an `error` run, reported, never a crash
        return fr.Source(name, error=f"{type(e).__name__}: {str(e)[:300]}")


# --- clients: the only code that touches the network ---------------------------------------


def google_id_token(audience: str) -> str:
    url = f"{METADATA_IDENTITY}?{urllib.parse.urlencode({'audience': audience})}"
    req = urllib.request.Request(url, headers={"Metadata-Flavor": "Google"})
    with urllib.request.urlopen(req, timeout=10) as r:
        return r.read().decode()


def bigquery_client(project: str):
    from google.cloud import bigquery

    return bigquery.Client(project=project, location=LOCATION)


def s3_client(role_arn: str, audience: str, region: str):
    """STS AssumeRoleWithWebIdentity needs no AWS credentials: the Google token is the proof."""
    import boto3
    from botocore import UNSIGNED
    from botocore.config import Config

    sts = boto3.client("sts", region_name=region, config=Config(signature_version=UNSIGNED))
    creds = sts.assume_role_with_web_identity(
        RoleArn=role_arn,
        RoleSessionName="lhs-freshness",
        WebIdentityToken=google_id_token(audience),
        DurationSeconds=900,
    )["Credentials"]
    return boto3.client(
        "s3",
        region_name=region,
        aws_access_key_id=creds["AccessKeyId"],
        aws_secret_access_key=creds["SecretAccessKey"],
        aws_session_token=creds["SessionToken"],
    )


def snowflake_connection(account: str):
    import snowflake.connector

    con = snowflake.connector.connect(
        account=account,
        authenticator="WORKLOAD_IDENTITY",
        workload_identity_provider="GCP",
        role="LHS_FRESHNESS",
        warehouse="LHS_WH",
        login_timeout=60,
    )
    with con.cursor() as cur:
        cur.execute("USE SECONDARY ROLES NONE")
    return con


# --- the run --------------------------------------------------------------------------------


def run(settings: dict, now: datetime, clients: dict | None = None) -> fr.Report:
    """One check. `clients` maps bigquery / s3 / snowflake to factories (tests pass fakes)."""
    c = clients or {
        "bigquery": lambda: bigquery_client(settings["project"]),
        "s3": lambda: s3_client(
            settings["aws_role_arn"], settings["aws_audience"], settings["aws_region"]
        ),
        "snowflake": lambda: snowflake_connection(settings["snowflake_account"]),
    }
    bq = read("bigquery", lambda: read_bigquery(c["bigquery"](), settings["bq_table"]))
    aws = read("aws", lambda: read_aws(c["s3"](), settings["aws_bucket"]))
    if fr.snowflake_retired(now.date(), settings["snowflake_until"]):
        sf = fr.Source("snowflake", retired=True)
    else:

        def snowflake_days() -> fr.Days:
            con = c["snowflake"]()
            try:
                return read_snowflake(con)
            finally:
                con.close()

        sf = read("snowflake", snowflake_days)
    return fr.evaluate(now, bq, sf, aws, settings["exempt"], settings["settle"])


def check(request=None):
    """HTTP entry point (Cloud Scheduler, OIDC-authenticated). 200 for fresh or stale (the
    check ran; the log line carries the verdict), 500 when a cloud couldn't be read."""
    report = run(env_settings(dict(os.environ)), datetime.now(UTC).replace(tzinfo=None))
    print(json.dumps(report.log_entry()), file=sys.stdout, flush=True)
    return (report.summary(), 500 if report.status == fr.ERROR else 200)
