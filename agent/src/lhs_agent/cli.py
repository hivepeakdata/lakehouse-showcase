"""`agent serve | ask | tools | proof`: the phase 4 agent (docs/phase4-design.md, D3-D5).

Credentials come from the lhs-agent CLI profile (an assume-role profile on the owner's Identity
Center session, like lhs-dbt). `proof` also uses that profile's source profile (the SSO admin
session) for what lhs-agent must not do itself: listing lhs_gold_pii's tables and IAM's policy
simulator.
"""

from __future__ import annotations

import argparse
import json
import sys

from lhs_agent import config


def build_tools(tool_config: config.ToolConfig = config.DEFAULT_TOOLS, session=None):
    import boto3

    from lhs_agent.athena import AthenaRunner
    from lhs_agent.catalog import Catalog, DbtManifest
    from lhs_agent.tools import LakehouseTools

    session = session or boto3.Session(profile_name=config.PROFILE, region_name=config.REGION)
    catalog = Catalog(session.client("glue"), DbtManifest(), tool_config)
    return LakehouseTools(catalog, AthenaRunner(session.client("athena")), tool_config)


def cmd_serve(args: argparse.Namespace) -> None:
    from lhs_agent.server import build_server

    build_server(build_tools()).run("stdio")


def cmd_tools(args: argparse.Namespace) -> None:
    """Calls one tool as the model would, for checking by hand."""
    tools = build_tools()
    fn = {f.__name__: f for f in tools.functions()}[args.tool]
    out = fn(args.arg) if args.arg is not None else fn()
    print(json.dumps(json.loads(out), indent=2))


def cmd_ask(args: argparse.Namespace) -> None:
    from lhs_agent.model import ask

    tools = build_tools(config.ToolConfig(descriptions=not args.names_only, metrics=args.metrics))
    a = ask(args.question, tools, effort=args.effort)
    print(a.text)
    print("\n--- queries")
    for q in a.queries:
        print(json.dumps({k: v for k, v in q.items() if k != "submitted"}))
    u = a.usage
    print(
        f"\n--- {u.requests} requests, {a.elapsed_s:.0f} s, stop {a.stop_reason}; tokens: "
        f"input {u.input}, cache write {u.cache_write}, cache read {u.cache_read}, "
        f"output {u.output}; cost ${u.cost_usd:.4f} (Bedrock list price, US profile)"
    )


def cmd_proof(args: argparse.Namespace) -> None:
    import boto3
    import botocore.session

    from lhs_agent import proof as p
    from lhs_agent.athena import AthenaRunner

    agent = boto3.Session(profile_name=config.PROFILE, region_name=config.REGION)
    tools = build_tools(session=agent)
    if args.measure:
        p.measure(tools)
        return
    source = botocore.session.Session(profile=config.PROFILE).get_scoped_config()
    admin = boto3.Session(profile_name=source["source_profile"], region_name=config.REGION)
    account = agent.client("sts").get_caller_identity()["Account"]
    buckets = {z: f"lhs-{account}-{z}" for z in ("lakehouse", "truth")}

    proof = p.Proof()
    print(f"as {agent.client('sts').get_caller_identity()['Arn']}")
    p.reads(proof, tools, p.pii_tables_via_admin(admin))
    p.writes(proof, tools, AthenaRunner(agent.client("athena")))
    sizes = p.measure(tools)
    p.cutoff(proof, tools, p.workgroup_cutoff(admin), sizes)
    p.simulate(proof, admin, account, buckets)
    print("agent proof passed" if proof.ok else "agent proof FAILED")
    sys.exit(0 if proof.ok else 1)


def main() -> None:
    parser = argparse.ArgumentParser(prog="agent", description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("serve", help="the MCP server over stdio (for Claude Code's .mcp.json)")

    tools = sub.add_parser("tools", help="call one tool as lhs-agent and print its JSON")
    tools.add_argument(
        "tool", choices=["list_tables", "describe_table", "list_metrics", "run_query"]
    )
    tools.add_argument("arg", nargs="?", help="the table (describe_table) or SQL (run_query)")

    ask = sub.add_parser("ask", help="answer one question with Claude on Bedrock (costs tokens)")
    ask.add_argument("question")
    ask.add_argument("--effort", default=config.EFFORT, choices=["low", "medium", "high", "xhigh"])
    ask.add_argument("--names-only", action="store_true", help="no descriptions (D6 arm 1)")
    ask.add_argument("--no-metrics", dest="metrics", action="store_false", help="no list_metrics")

    proof = sub.add_parser("proof", help="D5's proof: masked reads, denials, cutoff, simulator")
    proof.add_argument("--measure", action="store_true", help="only measure gold's full scans")

    args = parser.parse_args()
    {"serve": cmd_serve, "tools": cmd_tools, "ask": cmd_ask, "proof": cmd_proof}[args.command](args)


if __name__ == "__main__":
    main()
