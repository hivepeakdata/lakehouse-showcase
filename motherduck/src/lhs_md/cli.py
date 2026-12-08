"""`md secret | counts | check | queries | pii`: MotherDuck and plain DuckDB over silver and gold (ADRs 0026-0027).

AWS credentials are always the lhs-motherduck role's short-lived session credentials, assumed
from the owner's SSO session (aws_session); DuckDB's own credential chain can't follow an
assume-role profile whose source is an SSO profile (slice 1).
The MotherDuck token is the owner's: `motherduck_token` in the environment, else the macOS
Keychain item `motherduck_token` (account `lhs`). It is never printed or written anywhere.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time

import duckdb

PROFILE = "lhs-motherduck"
REGION = "us-west-2"
SECRET = "lhs_s3"
DATABASE = "lhs"
SCHEMAS = ("lhs_gold", "lhs_silver")


def aws_session() -> dict[str, str]:
    """Fresh lhs-motherduck session credentials, valid for the full hour role chaining allows.

    The role is assumed here from the profile's source profile (the owner's SSO admin session)
    rather than taken from `aws configure export-credentials`, which returns the CLI's cached
    credentials, sometimes with only minutes left (slice 3). DuckDB's own credential chain can't
    follow an assume-role profile whose source is an SSO profile (slice 1), so the credentials
    are handed to it explicitly.
    """
    import boto3
    import botocore.session

    config = botocore.session.Session(profile=PROFILE).get_scoped_config()
    sts = boto3.Session(profile_name=config["source_profile"], region_name=REGION).client("sts")
    creds = sts.assume_role(
        RoleArn=config["role_arn"], RoleSessionName="lhs-md", DurationSeconds=3600
    )["Credentials"]
    return {
        "AccessKeyId": creds["AccessKeyId"],
        "SecretAccessKey": creds["SecretAccessKey"],
        "SessionToken": creds["SessionToken"],
        "Expiration": creds["Expiration"].isoformat(),
    }


def account_id() -> str:
    return subprocess.run(
        [
            "aws",
            "sts",
            "get-caller-identity",
            "--profile",
            PROFILE,
            "--query",
            "Account",
            "--output",
            "text",
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def motherduck_token() -> str:
    token = os.environ.get("motherduck_token") or os.environ.get("MOTHERDUCK_TOKEN")
    if token:
        return token
    found = subprocess.run(
        ["security", "find-generic-password", "-s", "motherduck_token", "-a", "lhs", "-w"],
        check=False,
        capture_output=True,
        text=True,
    )
    if found.returncode != 0:
        sys.exit("no MotherDuck token: set motherduck_token or add the Keychain item (README)")
    return found.stdout.strip()


def quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def s3_secret_sql(creds: dict[str, str], *, in_motherduck: bool) -> str:
    where = f"OR REPLACE SECRET {SECRET} IN MOTHERDUCK" if in_motherduck else f"SECRET {SECRET}"
    return (
        f"CREATE {where} (TYPE s3, KEY_ID {quote(creds['AccessKeyId'])}, "
        f"SECRET {quote(creds['SecretAccessKey'])}, SESSION_TOKEN {quote(creds['SessionToken'])}, "
        f"REGION '{REGION}')"
    )


def setup_sql(acct: str) -> str:
    # Attaches the existing Glue catalog. read_only is not enforced by MotherDuck 1.5.6 (slice 1:
    # an INSERT reached S3); the role's lack of write grants is the guarantee.
    return (
        f"CREATE DATABASE {DATABASE} (TYPE ICEBERG, endpoint_type 'glue', "
        f"warehouse '{acct}', \"secret\" {SECRET}, default_schema 'lhs_gold', read_only true)"
    )


def connect_motherduck() -> duckdb.DuckDBPyConnection:
    return duckdb.connect("md:", config={"motherduck_token": motherduck_token()})


def connect_local(acct: str) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    for ext in ("httpfs", "aws", "iceberg"):
        con.install_extension(ext)
        con.load_extension(ext)
    con.execute(s3_secret_sql(aws_session(), in_motherduck=False))
    con.execute(
        f"ATTACH '{acct}' AS {DATABASE} (TYPE iceberg, ENDPOINT_TYPE glue, SECRET {SECRET})"
    )
    return con


def refresh_sql(creds: dict[str, str], acct: str) -> list[str]:
    """Replace the secret, then recreate the database so it signs with the new credentials.

    Slice 1: after a night, the existing database kept failing with 403 on the catalog's
    /v1/config even after the secret was replaced and the client reattached, while a database
    created from the same new secret worked at once. The database is only a pointer to the Glue
    catalog (MotherDuck stores no table data for it), so recreating it costs nothing and
    drops nothing in AWS.
    """
    return [
        s3_secret_sql(creds, in_motherduck=True),
        f"DROP DATABASE IF EXISTS {DATABASE}",
        setup_sql(acct),
    ]


def cmd_secret(_: argparse.Namespace) -> None:
    creds = aws_session()
    con = connect_motherduck()
    for sql in refresh_sql(creds, account_id()):
        con.execute(sql)
    print(
        f"secret {SECRET} stored and database {DATABASE} recreated; expires {creds['Expiration']}"
    )


def cmd_counts(args: argparse.Namespace) -> None:
    con = connect_local(account_id()) if args.local else connect_motherduck()
    tables = con.execute(
        f"SELECT schema_name, table_name FROM duckdb_tables() WHERE database_name = '{DATABASE}' "
        "ORDER BY 1, 2"
    ).fetchall()
    for schema, table in tables:
        start = time.time()
        n = con.execute(f'SELECT count(*) FROM {DATABASE}."{schema}"."{table}"').fetchone()[0]
        print(f"{schema}.{table} {n} {time.time() - start:.1f}s")


def cmd_check(args: argparse.Namespace) -> None:
    import boto3

    from lhs_md.check import check

    acct = account_id()
    engines = {}
    if not args.no_motherduck:
        cmd_secret(args)  # fresh credentials and database, so a stale one can't fail the check
        engines["motherduck"] = connect_motherduck
    if not args.no_local:
        engines["duckdb"] = lambda: connect_local(acct)
    session = boto3.Session(profile_name=PROFILE, region_name=REGION)
    if not check(REGION, SCHEMAS, session, engines, DATABASE):
        sys.exit(1)


def cmd_queries(args: argparse.Namespace) -> None:
    from lhs_md.queries import run

    if not run(connect_motherduck(), REGION, DATABASE, args.show):
        sys.exit(1)


def cmd_pii(args: argparse.Namespace) -> None:
    import boto3
    import botocore.session

    from lhs_md.pii import run

    acct = account_id()
    engines = {}
    if not args.no_motherduck:
        cmd_secret(args)
        engines["motherduck"] = connect_motherduck
    if not args.no_local:
        engines["duckdb"] = lambda: connect_local(acct)
    source = botocore.session.Session(profile=PROFILE).get_scoped_config()["source_profile"]
    admin = boto3.Session(profile_name=source, region_name=REGION)
    if not run(admin, acct, f"lhs-{acct}-lakehouse", engines, DATABASE):
        sys.exit(1)


def main() -> None:
    parser = argparse.ArgumentParser(prog="md", description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(required=True)
    sub.add_parser("secret", help="store fresh session credentials and recreate the lhs database")
    counts = sub.add_parser("counts", help="row count of every table")
    counts.add_argument("--local", action="store_true", help="plain DuckDB on this machine")
    chk = sub.add_parser("check", help="cross-engine fingerprint: Athena vs MotherDuck vs DuckDB")
    chk.add_argument("--no-motherduck", action="store_true", help="skip MotherDuck")
    chk.add_argument("--no-local", action="store_true", help="skip plain DuckDB")
    pii = sub.add_parser("pii", help="PII proof: denied raw reads, masked emails, LF grants")
    pii.add_argument("--no-motherduck", action="store_true", help="skip MotherDuck")
    pii.add_argument("--no-local", action="store_true", help="skip plain DuckDB")
    qs = sub.add_parser("queries", help="showcase queries on Athena and MotherDuck, with cost")
    qs.add_argument("--show", type=int, default=5, help="rows to print per query")
    for name, fn in (
        ("secret", cmd_secret),
        ("counts", cmd_counts),
        ("check", cmd_check),
        ("queries", cmd_queries),
        ("pii", cmd_pii),
    ):
        sub.choices[name].set_defaults(fn=fn)
    args = parser.parse_args()
    args.fn(args)


if __name__ == "__main__":
    main()
