# agent

Phase 4's agent: an MCP server of four read-only tools on masked `lhs_gold`, run on the owner's
machine as the `lhs-agent` role, and the same tools on Claude through Amazon Bedrock
(ADRs [0044](../docs/adr/0044-the-agent-reaches-claude-through-bedrock-under-iam-with-no-keys.md)
and [0045](../docs/adr/0045-the-agent-tools-are-our-own-mcp-server-run-locally-read-only-on-masked-gold.md);
design: [phase 4](../docs/phase4-design.md), D3-D7).

| Tool | What it returns |
| --- | --- |
| `list_tables` | gold's tables, with dbt's description of each |
| `describe_table` | columns and types (Glue), descriptions, `pii` classes, unique keys, references and the contract version (dbt manifest) |
| `list_metrics` | slice 2's MetricFlow metrics, from `dbt/target/semantic_manifest.json` |
| `run_query` | one `SELECT` or `WITH ... SELECT` in workgroup `lhs-agent`: a row limit of at most 1,000, at most 100 rows returned, bytes scanned |

Needs: the `lhs-agent` profile (runbook step 12), and `dbt/target/` from `dbt parse` (no AWS).

```bash
uv sync
uv run pytest                             # fake Glue and Athena, no model, no network
uv run ruff check . && uv run ruff format .
uv run agent tools list_tables            # one tool, as lhs-agent (LHS_AGENT_PROFILE)
uv run agent tools describe_table fct_transactions
uv run agent tools run_query "SELECT count(*) FROM dim_user"
uv run agent proof                        # D5: masked reads, denials, CTAS, scan cutoff, simulator
uv run agent serve                        # MCP on stdio; Claude Code starts it from ../.mcp.json
```

`agent ask "<question>"` runs the tool runner on Bedrock: `config.MODEL`, which is
`us.anthropic.claude-sonnet-4-6` (ADR 0044's amendment), with adaptive thinking, explicit
effort, and the system prompt and tools cached. It prints the SQL it ran, the tokens and the
cost. It bills the AWS account, so keep it to a few questions.

## The evaluation (slice 4, ADR 0046)

About 40 questions generated from truth with a fixed seed, an answer key computed only as
`lhs-reconcile` (kept in `eval-out/`, gitignored), and the agent scored by rule in D6's three
arms: names only, plus descriptions, plus metrics. Results: [docs/agent-eval.md](../docs/agent-eval.md).

```bash
AWS_PROFILE=lhs-reconcile ../scripts/dbt_run.sh reconcile   # fresh truth copies (ADR 0024)
uv run agent eval key                     # as lhs-reconcile; keeps a question only if truth == gold
uv run agent eval run --arm 3 --only canceled_purchases_on_day-1 --cap 15   # a pilot
uv run agent eval run --arm all --cap 15  # the ablation (costs tokens; stops before the cap)
uv run agent eval run --arm 3 --effort low --cap 15
uv run agent eval report                  # accuracy per arm and band, cost, failures
```

`--cap` is for all of slice 4: every answer, grade and Athena query goes to `eval-out/spend.json`,
and the harness stops before the ledger plus a reserve would pass it. A stopped run resumes.
The harness refuses to run if gold changed since the key (a daily run rebuilt it).
