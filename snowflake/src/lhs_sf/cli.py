"""`sf setup | semantic | check | pii | ask | eval`: Snowflake and Cortex Analyst on the same gold
and the same evaluation (docs/phase4-design.md D8, slice 5; ADR 0047). See snowflake/README.md.

Snowflake credentials are key pairs named in ~/.snowflake/connections.toml (`lhs`, the owner's
user, for set-up and proofs; `lhs_cortex`, the service user, for the evaluation). AWS reads use
the owner's Identity Center profiles, as the other projects do.
"""

from __future__ import annotations

import argparse
import re
import sys

from lhs_sf import config

DOLLARS = "$" * 2  # Snowflake's dollar-quoted literal


def _aws_account_id() -> str:
    import boto3

    sts = boto3.Session(profile_name="lhs-showcase-readonly").client("sts")
    return sts.get_caller_identity()["Account"]


def cmd_setup(args: argparse.Namespace) -> None:
    from lhs_sf import setup
    from lhs_sf.conn import connect

    con = connect()
    if args.step == "freshness":
        _setup_freshness(con, args)
        return
    if args.step in ("gcp-trust", "gcp"):
        _setup_gcp(con, args)
        return
    if args.step == "values":
        print(setup.tfvars(setup.trust_values(con)), end="")
        return
    values = setup.aws_values(args.aws_account_id or _aws_account_id())
    values["volume_external_id"] = setup.volume_external_id(con)
    if args.step == "trust":
        setup.run_file(con, "10_trust.sql", values)
        print("\nFor terraform/lakehouse/terraform.tfvars (then plan and apply, with the OK):\n")
        print(setup.tfvars(setup.trust_values(con)), end="")
        return
    if not config.CORTEX_PUBLIC_KEY.exists():
        sys.exit(f"{config.CORTEX_PUBLIC_KEY} not found: see snowflake/README.md (key pairs)")
    values["sync_interval_seconds"] = config.SYNC_INTERVAL_SECONDS
    values["cortex_public_key"] = "".join(
        line
        for line in config.CORTEX_PUBLIC_KEY.read_text().splitlines()
        if line and not line.startswith("-----")
    )
    setup.run_file(con, "20_objects.sql", values)


def _setup_gcp(con, args: argparse.Namespace) -> None:
    """Phase 5 slice 2: the integrations, an apply of terraform/gcp, then the pipe (30_gcp.sql)."""
    from lhs_sf import gcp

    project = args.gcp_project or config.GCP_PROJECT
    if not project:
        sys.exit("--gcp-project (or $LHS_GCP_PROJECT) is required")
    values = gcp.values(project)
    if args.step == "gcp-trust":
        gcp.run_step(con, "trust", values)
        print("\nFor terraform/gcp/terraform.tfvars (then plan and apply, with the OK):\n")
        print(gcp.tfvars(gcp.service_accounts(con)), end="")
        return
    gcp.run_step(con, "objects", values)


def _setup_freshness(con, args: argparse.Namespace) -> None:
    """Phase 5 slice 4: the freshness function's service user (40_freshness.sql, ADR 0055)."""
    from lhs_sf import setup

    if not args.subject or not re.fullmatch(r"[0-9]{10,30}", args.subject):
        sys.exit(
            "--subject is the function's service account unique id (10-30 digits): "
            "terraform -chdir=terraform/gcp output -json freshness_trust"
        )
    setup.run_file(con, "40_freshness.sql", {"subject": args.subject})


def cmd_gcp_reload(args: argparse.Namespace) -> None:
    """Load files the pipe refused, after the cause is fixed (runbooks/gcp.md, ADR 0052)."""
    from lhs_sf import gcp
    from lhs_sf.conn import connect, query

    con = connect(warehouse=config.WAREHOUSE)
    cur = con.cursor()
    cur.execute(f"DESC PIPE {gcp.PIPE}")
    cols = [d[0].lower() for d in cur.description]
    definition = dict(zip(cols, cur.fetchone(), strict=True))["definition"]
    already = gcp.loaded_files(con, args.files)
    if already and not args.into:
        sys.exit(f"already loaded (a reload would duplicate their rows): {', '.join(already)}")
    sql = gcp.reload_sql(definition, args.files, args.into)
    print(sql)
    if args.dry_run:
        return
    for row in query(con, sql):
        print(row)


def cmd_semantic(args: argparse.Namespace) -> None:
    from lhs_sf import semantic

    text = semantic.render()
    if args.check:
        current = config.SEMANTIC_YAML.read_text() if config.SEMANTIC_YAML.exists() else ""
        if current != text:
            sys.exit(f"{config.SEMANTIC_YAML} is stale: run `uv run sf semantic --write`")
        print(f"{config.SEMANTIC_YAML.name} is up to date")
        return
    config.SEMANTIC_YAML.write_text(text)
    print(f"wrote {config.SEMANTIC_YAML}")
    if args.write:
        return
    from lhs_sf.conn import connect, query

    if DOLLARS in text:
        sys.exit("the semantic view's YAML contains a dollar-quote; it can't be sent as one")
    con = connect(warehouse=config.WAREHOUSE)
    schema = config.SEMANTIC_VIEW.rsplit(".", 1)[0]
    call = f"CALL SYSTEM{'$'}CREATE_SEMANTIC_VIEW_FROM_YAML('{schema}', {DOLLARS}{text}{DOLLARS})"
    print(query(con, call)[0][0])
    query(
        con, f"GRANT SELECT ON SEMANTIC VIEW {config.SEMANTIC_VIEW} TO ROLE {config.ANALYST_ROLE}"
    )
    print(f"granted SELECT on {config.SEMANTIC_VIEW} to {config.ANALYST_ROLE}")


def cmd_check(args: argparse.Namespace) -> None:
    from lhs_sf import check

    sys.exit(0 if check.run() else 1)


def cmd_pii(args: argparse.Namespace) -> None:
    from lhs_sf import pii

    sys.exit(0 if pii.run(args.aws_account_id or _aws_account_id()) else 1)


def cmd_ask(args: argparse.Namespace) -> None:
    from lhs_sf import cortex

    a = cortex.ask(args.question, cortex.Cortex(), args.kind)
    print(a.text)
    print(f"\n--- {a.elapsed_s:.0f} s; {a.usage.credits:.4f} credits (${a.usage.cost_usd:.4f})")


def cmd_eval(args: argparse.Namespace) -> None:
    """The full question set through Cortex Analyst, by the agent's harness (ADR 0046)."""
    import boto3
    from lhs_agent import config as agent_config
    from lhs_agent.athena import AthenaRunner
    from lhs_agent.eval import harness, key
    from lhs_agent.eval.grade import grade
    from lhs_agent.model import bedrock_client

    from lhs_sf import cortex

    k = key.Key.load()
    session = boto3.Session(profile_name=agent_config.PROFILE, region_name=agent_config.REGION)
    fp = AthenaRunner(session.client("athena")).run(key.FINGERPRINT_SQL).rows[0]
    if fp != k.fingerprint:
        sys.exit(f"gold changed since the key was computed ({fp} != {k.fingerprint})")
    client = bedrock_client()
    backend = cortex.Cortex()
    log_dir = key.OUT / "cortex"
    spec = harness.RunSpec(arm=0, effort="auto", model="analyst", backend="cortex")
    harness.run(
        k,
        spec,
        # Cortex gets the question's text only: the ANSWER-line format is for the Bedrock agent,
        # and the harness reads Cortex's answer from its result instead (cortex.read_answer).
        ask=lambda _prompt, _tools, text, kind, **_kw: cortex.ask(text, backend, kind, log_dir),
        tools=None,
        grade=lambda q, r, reply, tpl: grade(client, q, r, reply, tpl),
        ledger=harness.Ledger(key.OUT / "spend-slice5.json"),  # slice 5's own cap
        cap_usd=args.cap,
        only=set(args.only.split(",")) if args.only else None,
        limit=args.limit,
        errors=(*harness.RECORDED_ERRORS, cortex.CortexError),
        pass_question=True,
    )


def main() -> None:
    parser = argparse.ArgumentParser(prog="sf", description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)

    s = sub.add_parser("setup", help="create Snowflake's objects from sql/ (ACCOUNTADMIN)")
    s.add_argument("step", choices=["trust", "values", "objects", "gcp-trust", "gcp", "freshness"])
    s.add_argument("--aws-account-id", help="default: from lhs-showcase-readonly")
    s.add_argument("--gcp-project", help="phase 5's GCP project (default: $LHS_GCP_PROJECT)")
    s.add_argument("--subject", help="freshness: the function's service account unique id")

    r = sub.add_parser("gcp-reload", help="load files the pipe refused, once fixed (phase 5)")
    r.add_argument("files", nargs="+", help="file names as COPY_HISTORY gives them")
    r.add_argument("--dry-run", action="store_true", help="print the statement only")
    r.add_argument("--into", help="another table (a scratch copy), for a proof")

    m = sub.add_parser("semantic", help="generate the semantic view's YAML and create the view")
    m.add_argument("--write", action="store_true", help="only write semantic/lhs_gold.yaml")
    m.add_argument("--check", action="store_true", help="fail if the YAML is stale")

    sub.add_parser("check", help="Snowflake's fingerprint of every gold table equals Athena's")
    p = sub.add_parser("pii", help="masked emails; lhs_gold_pii, silver, truth refused (D8)")
    p.add_argument("--aws-account-id")

    a = sub.add_parser("ask", help="one question to Cortex Analyst (costs a message)")
    a.add_argument("question")
    a.add_argument("--kind", default="rubric", help="count, money, rate, date, month, list, ...")

    e = sub.add_parser("eval", help="the key's questions through Cortex Analyst (costs credits)")
    e.add_argument(
        "--cap",
        type=float,
        required=True,
        help="USD for all of slice 5 (eval-out/spend-slice5.json)",
    )
    e.add_argument("--only", help="comma-separated question ids")
    e.add_argument("--limit", type=int)

    args = parser.parse_args()
    {
        "setup": cmd_setup,
        "semantic": cmd_semantic,
        "gcp-reload": cmd_gcp_reload,
        "check": cmd_check,
        "pii": cmd_pii,
        "ask": cmd_ask,
        "eval": cmd_eval,
    }[args.command](args)


if __name__ == "__main__":
    main()
