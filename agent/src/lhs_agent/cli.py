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
        f"output {u.output}; cost ${u.cost_usd:.4f} (Bedrock list price, {u.model})"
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


def cmd_eval(args: argparse.Namespace) -> None:
    """Slice 4 (D6, ADR 0046): `key` as lhs-reconcile, `run` as lhs-agent, `report` offline."""
    import boto3

    from lhs_agent.athena import AthenaRunner
    from lhs_agent.eval import harness, key, report

    if args.eval_command == "key":
        s = boto3.Session(profile_name=key.RECONCILE_PROFILE, region_name=config.REGION)
        who = s.client("sts").get_caller_identity()["Arn"]
        if "/lhs-reconcile/" not in who:
            sys.exit(f"the key is computed only as lhs-reconcile (ADR 0017), not {who}")
        runner = AthenaRunner(
            s.client("athena"), workgroup=key.RECONCILE_WORKGROUP, database="lhs_reconcile"
        )
        k = key.build(runner, seed=args.seed)
        k.save()
        print(f"{len(k.questions)} questions, {len(k.dropped)} drops; written to {key.KEY_PATH}")
        return

    k = key.Key.load()
    if args.eval_command == "report":
        print(report.render(k))
        return

    from lhs_agent.eval.grade import grade
    from lhs_agent.model import ask, bedrock_client

    session = boto3.Session(profile_name=config.PROFILE, region_name=config.REGION)
    fp = AthenaRunner(session.client("athena")).run(key.FINGERPRINT_SQL).rows[0]
    if fp != k.fingerprint:
        sys.exit(
            f"gold changed since the key was computed ({fp} != {k.fingerprint}): "
            "run `agent eval key` again"
        )
    client = bedrock_client()
    ledger = harness.Ledger()
    arms = [1, 2, 3] if args.arm == "all" else [int(args.arm)]
    only = set(args.only.split(",")) if args.only else None
    for arm in arms:
        spec = harness.RunSpec(arm=arm, effort=args.effort)
        tools = build_tools(harness.ARMS[arm], session=session)
        harness.run(
            k,
            spec,
            ask=lambda prompt, t, **kw: ask(prompt, t, client=client, **kw),
            tools=tools,
            grade=lambda q, r, reply, tpl: grade(client, q, r, reply, tpl),
            ledger=ledger,
            cap_usd=args.cap,
            only=only,
            limit=args.limit,
        )
    print(f"slice 4 spend so far: ${ledger.total:.2f} of ${args.cap:.2f}")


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

    ev = sub.add_parser("eval", help="slice 4's evaluation: key (lhs-reconcile), run, report")
    evs = ev.add_subparsers(dest="eval_command", required=True)
    k = evs.add_parser("key", help="draw the questions and compute the key as lhs-reconcile")
    k.add_argument("--seed", type=int, default=46)
    r = evs.add_parser("run", help="answer the key's questions on Bedrock (costs tokens)")
    r.add_argument("--arm", default="all", choices=["1", "2", "3", "all"])
    r.add_argument("--effort", default=config.EFFORT, choices=["low", "medium", "high"])
    r.add_argument("--cap", type=float, required=True, help="USD for all of slice 4 (ledger)")
    r.add_argument("--only", help="comma-separated question ids")
    r.add_argument("--limit", type=int, help="answer at most this many")
    evs.add_parser("report", help="accuracy, cost and failures from the run files")

    args = parser.parse_args()
    {"serve": cmd_serve, "tools": cmd_tools, "ask": cmd_ask, "proof": cmd_proof, "eval": cmd_eval}[
        args.command
    ](args)


if __name__ == "__main__":
    main()
