# ADR 0045: The agent's tools are an MCP server of our own, run locally under a read-only role on masked gold

- Status: Accepted, 2026-12-08: the owner decided phase 4 D4 (A) and D5. Slice 3 checked
  D4 D (an AWS-published server) and built and proved A.
- Date: 2026-12-08

## Context

The agent answers questions about gold in plain language. It needs to find tables, read what
the columns mean, know the metric definitions (ADR 0043) and run SQL. The same tools must serve
two uses: an interactive demo in Claude Code, and slice 4's evaluation through the Anthropic
SDK's tool runner on the Bedrock client. If the two used different tools, the score would
measure an agent nobody uses.

D4 D asked whether AWS publishes an MCP server that would do. The closest is awslabs'
`aws-dataprocessing-mcp-server` 0.1.28. Running a query needs `--allow-write`, and reading the
rows needs `--allow-sensitive-data-access`. With both set, the same server also offers the
model tools that create and delete workgroups, data catalogs and saved queries. It has no row
cap, and it knows nothing of dbt's descriptions, keys or metrics.

## Decision

1. **A small MCP server in `agent/` (uv project), four tools:**
   - `list_tables`;
   - `describe_table`: types from Glue; descriptions, `contract_version`, unique keys,
     references and `pii` classes from the dbt manifest;
   - `list_metrics`: slice 2's `metrics_catalog.py`, imported, not copied;
   - `run_query`: one SELECT or WITH ... SELECT, a row limit added or lowered to 1,000, and at
     most 100 rows returned to the model.

   The tool functions are plain Python. `server.py` registers them with MCP, marked read-only
   and non-destructive. `model.py` wraps the same functions for the SDK's tool runner.
2. **It runs on the owner's machine,** started by Claude Code from `.mcp.json`
   (`uv run --project agent agent serve`). It runs as `lhs-agent`, assumed from the Identity
   Center session. Nothing runs in AWS between questions, so nothing bills while idle.
3. **`lhs-agent` is the most restricted reader in the account:**
   - Glue and S3 read on `lhs_gold` only;
   - ADR 0038's raw-PII denies, plus explicit denies on truth (`lhs_truth`, the reconcile
     copies, the truth bucket);
   - no Glue or S3 write;
   - Athena only in its own workgroup, `lhs-agent`, with enforced settings, results under
     `ops/athena/agent/` and a scan cutoff of 200 MiB per query. The largest single gold scan
     is `fct_transactions` at 53.3 MB, and all nine tables together are 55.7 MB. The cutoff
     leaves room for any honest query and stops runaway ones.
4. **`run_query`'s SQL check is defence in depth; IAM is what makes the role read-only.** The
   check refuses writes before they cost a query. IAM refuses them if the check is ever wrong.
5. **Tool results are data, never instructions.** The system prompt says so. Because gold is
   masked, even a misled agent has no raw PII to give away.
6. **Descriptions come from the dbt manifest,** with Glue as the fallback. Prod Glue has no
   descriptions until its next build with ADR 0042's `persist_docs`. Either way it is the same
   text.

## Proof (2026-12-08, `uv run agent proof`, as `lhs-agent`)

- **Masked emails:** a read of `dim_user` returned 2,196 emails, none unmasked.
- **Implicit denies at the database:** reads of silver's four PII tables, `lhs_silver`,
  `lhs_stream` and `lhs_gold_dev` failed on `glue:GetDatabase`.
- **Explicit denies:** reads of `lhs_gold_pii`, `lhs_truth` and `lhs_reconcile` failed on an
  explicit deny.
- **CTAS:** the tool refused it. Sent to Athena directly, it failed on `glue:CreateTable`.
- **Scan cutoff:** a 267 MB query failed with "Bytes scanned limit was exceeded".
- **Policy simulator:** it agreed on all 27 cases (first written as 29, a miscount).

`docs/phase4-design.md`, "As built: slice 3", records the messages.

## Alternatives considered

- **awslabs' data-processing MCP server (D4 D):** no code to write, but the flags that let it
  query also offer the model write tools, and it has no row cap or dbt context. It stays the
  answer for general Athena work.
- **The harness only, without MCP (D4 B):** less code, but no interactive demo.
- **Bedrock AgentCore or Bedrock Agents (D4 C):** managed runtimes behind an endpoint, the
  production answer for an agent with users. That is more AWS surface than a showcase with one
  user needs.
- **Read on silver as well:** more questions answerable, but silver holds raw PII and the
  simulator's deliberate corruption. Gold is the published, contracted layer.

## Consequences

- A new gold table is visible to the agent without a change: the grants cover `lhs_gold/*`.
  A new database is not.
- A gold table bigger than about 200 MiB to scan needs the cutoff raised in
  `terraform/lakehouse/silver_gold.tf` (`athena_bytes_cutoffs`), with a new measurement.
- `describe_table` needs `dbt/target/manifest.json`, and `list_metrics` needs
  `semantic_manifest.json`. Both come from `dbt parse`, with no AWS.
- Athena may leave files under `ops/athena/agent/` from a refused CTAS. The ops bucket's
  lifecycle rule expires them.
