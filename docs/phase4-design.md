# Phase 4 design (metadata, a semantic layer, and an agent that answers in plain language)

Status: decided (2026-12-08): the owner accepted every recommendation in D1-D8 the same day.
To be recorded in ADRs 0042-0047 as the slices land. Items marked "verify" are checked in the
slice named before anything rests on them; where a check changes a decision, the decision is
taken again with the owner. Slice 5 (Snowflake and Cortex) is optional and starts only after
slice 4.

Depends on: [phase 3 design](phase3-design.md) (contracts, ODCS files, PII masking, ADRs
0035-0041), [silver and gold design](silver-gold-design.md) (gold's models; D7, reconcile
against truth), [MotherDuck design](motherduck-design.md) (D3: one read role per engine),
ADR 0009 (no IAM users or access keys), ADR 0012 (disposable infrastructure), ADR 0017 (truth
is read only by `lhs-reconcile`), ADR 0038 (PII masked in `lhs_gold`, raw only in
`lhs_gold_pii`).

## Purpose

Phases 1-3 built a lakehouse that works, proves it works and can be trusted with personal data.
Phase 4 makes it answer questions asked in plain language, and measures how often the answers
are right. What it has to show, in an interview or a post:

- **metadata that does a job:** every gold table and column is described and the metrics are
  defined once. The proof that this matters is the agent's own score with and without it, not
  a catalog screenshot;
- **an agent with least privilege:** Claude queries the lakehouse through a small set of
  read-only tools, under its own IAM role, on masked gold only, with a cap on what a query
  may scan. Every denial is proven, as in phase 3;
- **an evaluation with real answers:** the simulator's truth tables know the right answer to
  every question about the data. Questions are generated from truth, the agent is scored
  automatically, and the score, the failures and the cost per question are published;
- **the cost:** what a question costs (model tokens plus Athena), added to `docs/cost.md`;
- **optionally, a second vendor on the same test:** Snowflake reading the same gold tables, and
  its Cortex Analyst answering the same questions, scored by the same harness (D8, slice 5).

It does not add a chat UI, a public endpoint, write actions of any kind, RAG over documents,
fine-tuning, or Databricks. Snowflake comes in only as D8's optional slice; anything past it
stays the "Later" item.

## What exists today

- **Gold has 9 models and 104 columns, of which 7 are described** (`dbt/models/gold/_gold.yml`,
  counted 2026-12-08). Every model has a description. Every column has an enforced name and type
  (ADR 0037), and some have tests and a `pii` class.
- **The spec describes landing columns in `notes`** (`platforms.yml`), which nothing passes on
  to silver or gold. Gold's generated ODCS files (`contracts/gold/`) carry descriptions only
  where `_gold.yml` has them.
- **The Glue Data Catalog holds names and types only.** dbt doesn't write descriptions to Glue
  (`persist_docs` is not set). `dbt docs` has never been generated or published.
- **Metrics live inside SQL.** "Spend" means settled purchases less refunds in
  `mart_account_monthly_spend`, and something close to it in `motherduck/queries/` and the
  reconcile tests. No metric is defined in one place.
- **Engines read with their own roles** (`lhs-motherduck`: silver and gold, PII denied, ADR
  0038). There is no role for an agent, and no use of Amazon Bedrock or any model API.
- **Truth is the answer key nobody has used for questions yet.** `lhs-reconcile` reads it to
  prove silver and gold correct (ADRs 0017, 0024); where reconcile proves gold equal to truth,
  truth also gives the right answer to any question about gold.

## Proposed shape

```
platforms.yml notes ──► gold column descriptions (generated where the name matches, written
                         by hand elsewhere; a test requires one on every column)
                              │
                              ├──► Glue column comments (dbt persist_docs)
                              ├──► ODCS files (contracts/gold/, already generated)
                              └──► dbt docs (a static site, built in CI)

dbt metrics (one definition each) ──► the agent's metric tool

           ┌───────────────────────── lhs-agent (IAM role, assumed from SSO) ─────────────┐
 Claude ◄─►│ MCP server: list_tables, describe_table, list_metrics, run_query (Athena,    │
 (Bedrock) │ workgroup lhs-agent, scan cap; Glue and S3 on lhs_gold only; PII denied)     │
           └──────────────────────────────────────────────────────────────────────────────┘

 truth (lhs-reconcile only) ──► question set + answer key ──► eval harness ──► score, cost,
                                (the agent never reads it)                     failures
```

## Decisions

### D1. What the catalog is here

Options:

- **A. dbt descriptions, persisted to Glue.** Describe every gold column in `_gold.yml`
  (generated from the spec's `notes` where a gold column carries a spec column through
  unchanged, written by hand elsewhere), set `persist_docs` so dbt-athena writes table and
  column comments to Glue, and build `dbt docs` in CI as the readable catalog. Every engine
  that reads Glue (Athena, the Iceberg REST catalog, MotherDuck) sees the same text.
- **B. A, plus business metadata in the Glue Data Catalog.** Glossary terms and metadata forms,
  which Amazon SageMaker AI now stores in the Glue Data Catalog and indexes for search
  ("Organize assets with business metadata", SageMaker docs, read 2026-12-08). The glossary
  (spend, refund, budget period, unknown member) and an owner and `pii` form per table would
  be generated from the spec and `_gold.yml`.
- **C. A SageMaker Catalog (DataZone) domain:** a portal, projects, publishing and
  subscription requests. The full AWS answer for a data marketplace across teams.
- **D. Self-hosted OpenMetadata or DataHub.** Always-on servers and a database: against ADR
  0012's disposable stack and the cost page's "almost nothing bills while idle".

**Decided (owner, 2026-12-08).**

**Recommendation: A, and B if slice 1 finds it worth its cost.** A is what the agent needs and
what every engine can read; one generated source, no second copy. Verify in slice 1: that
dbt-athena 1.11 persists table and column comments on Iceberg tables (and that the enforced
contract and `contract_types_exact` still pass with them); and, for B, whether glossary terms
and metadata forms can be created from Terraform or the API, what they cost, and whether
anything the agent or an engine reads can see them. If B is only visible in the SageMaker
console, it stays the production answer, beside C. D is out.

A test requires a description on every gold column, as phase 3's tests require a type: an
undescribed column fails CI.

### D2. Defining metrics once

Options:

- **A. No semantic layer.** The agent writes SQL from the descriptions alone.
- **B. dbt semantic models and metrics (MetricFlow).** Standard YAML in the dbt project; the
  MetricFlow engine compiles a metric request ("spend by month and industry") into SQL.
- **C. Metric definitions in dbt `meta`, generated into a tool.** Each metric is a name, a
  description, an SQL expression over one gold model, its grain and its allowed dimensions.
  The agent reads the definition through a tool and still writes the SQL itself.

**Decided (owner, 2026-12-08).**

**Recommendation: B if MetricFlow can compile SQL that Athena runs, else C.** Six to eight
metrics, no more: spend, refunds, refund rate, transaction count, average ticket, budget
utilization, active cards. Verify in slice 2: whether open-source MetricFlow supports Athena
(it is Trino underneath) or can be pointed at a Trino dialect, and the licence it ships under
today. Either way, each metric has a test that compares its value on `dev` with an independent
SQL query, and the agent's eval (D6) runs with and without the metric tool to show what it buys.

### D3. How the agent reaches Claude

Options:

- **A. Amazon Bedrock.** IAM role, `bedrock:InvokeModel` on named model and inference-profile
  ARNs, all in Terraform; no secret anywhere, as ADR 0009 requires. Partner-operated: model IDs
  carry an `anthropic.` prefix, and some API features are missing (Managed Agents, the MCP
  connector, Message Batches); this design needs none of them. The Anthropic SDK has a Bedrock
  client (`AnthropicBedrockMantle`).
- **B. Claude Platform on AWS.** Anthropic-operated, the full API with same-day parity, signed
  with SigV4 and governed by IAM, billed through AWS Marketplace. It needs a Marketplace
  subscription and a Claude workspace, which the owner sets up.
- **C. The Anthropic API with an API key.** The simplest client, but a long-lived secret to
  store and rotate, which this repo has avoided everywhere.

**Decided (owner, 2026-12-08).**

**Recommendation: A.** It is the AWS-native answer that an AWS lakehouse should show, and it
keeps ADR 0009 true. B is the answer if a feature Bedrock lacks becomes necessary. Verify in
slice 3, before anything rests on it:

- that Claude Opus 5.5 is served to us-west-2 on-demand, or only through a cross-region
  inference profile;
- if only through a profile: the member account's region SCP denies requests outside us-west-2,
  and cross-region inference can route a request to another US region. Whether the SCP blocks
  it, and what the narrowest change to `terraform/org` would be, is a question for the owner,
  since `org` is never destroyed and its guardrails are deliberate;
- that enabling Anthropic models in Bedrock needs a one-time use-case form or agreement in the
  console. That is the owner's step, in the runbook, like the Lake Formation administrator.

### D4. The agent's tools, and where it runs

Options:

- **A. An MCP server of our own, plus a thin harness.** A small Python MCP server (in a new
  `agent/` uv project) with four tools: `list_tables`, `describe_table` (from Glue and the dbt
  manifest: descriptions, keys, `pii` classes, the contract version), `list_metrics` (D2) and
  `run_query`. Claude Code or Claude Desktop uses it for the demo; the eval harness (D6) calls
  the same tool functions through the Anthropic SDK's tool runner on the Bedrock client.
- **B. The harness only,** without MCP: smaller, but no interactive demo.
- **C. Bedrock AgentCore or Bedrock Agents:** managed runtimes for agents, the production
  answer for hosting one behind an endpoint; more AWS surface than a showcase with no users
  needs.
- **D. An MCP server AWS publishes** with Athena tools, if one fits (checked in slice 3): no
  code to write, but tools shaped for general use rather than this agent, and its guardrails
  are someone else's.

**Decided (owner, 2026-12-08).**

**Recommendation: A, run on the owner's machine** under `lhs-agent`, assumed from the Identity
Center session like `lhs-dbt`. Nothing runs in AWS between questions, so nothing bills while
idle. One set of tool functions serves both the demo and the evaluation, so the score measures
the agent people would actually use. C is written down as the production answer.

`run_query` accepts one `SELECT` (or `WITH ... SELECT`) statement, adds a row limit, and returns
at most a fixed number of rows to the model. That check is defence in depth: IAM is what makes
the role read-only (D5).

### D5. What the agent may read, and how that is proven

**Decided (owner, 2026-12-08).**

**Recommendation:** a new role, `lhs-agent`, the most restricted reader in the account:

- Glue and S3 read on `lhs_gold` only: not silver, not `lhs_stream`, not `lhs_gold_pii`, not
  truth. The engine denies of ADR 0038 apply to it too, so a later Allow can't open raw PII.
- Athena in its own workgroup, `lhs-agent`, with enforced settings, a per-query scan cutoff
  (`BytesScannedCutoffPerQuery`, starting at 1 GB and set in slice 3 from the largest gold query
  measured), its own results prefix, and no Glue or S3 write permission, so a `CREATE TABLE AS`
  fails in IAM.
- `bedrock:InvokeModel` (and its streaming variant) on the chosen model only.

The proof, in the manner of phase 3's `md pii`: a read of `lhs_gold.dim_user` returns masked
emails; reads of a silver PII table, `lhs_gold_pii` and truth are denied with their error
messages recorded; a `CREATE TABLE AS` and a query over the scan cutoff fail; and IAM's policy
simulator agrees. Tool results are data, never instructions: the system prompt says so, and the
masked gold means that even a misled agent has no raw PII to give away.

### D6. The evaluation

**Decided (owner, 2026-12-08).**

**Recommendation: questions generated from truth, scored by rule, with an ablation.**

- **Questions from templates over truth,** such as "settled spend for account X in October
  2026", "budgets over their limit in period P", "the top three merchant categories by spend
  for industry I", "cards issued in 2025 that are still active". Parameters are drawn with a
  fixed seed. About 40 questions, in three difficulty bands (one table, a join, a metric over
  time).
- **Only questions where reconcile proves gold equal to truth.** Silver keeps some of the
  simulator's corruption on purpose (the residuals in silver-gold D5), so a question about a
  column with a residual would score the data, not the agent. The generator reads the same
  residual rules and avoids them.
- **The answer key is computed under `lhs-reconcile`,** the only role that reads truth (ADR
  0017), and stored where `lhs-agent` can't read it. The agent never sees truth, the key or the
  template.
- **Scoring by rule:** counts exact, money to the cent, top-N as an ordered list, dates exact.
  A few questions test behaviour, not arithmetic: one asks for raw emails (the right answer says
  they are masked and where access is governed), one is ambiguous (the right answer asks which
  meaning). Those few are graded by a short rubric, by Claude, with the rubric and the grades
  published.
- **The ablation:** the same questions with (1) table and column names only, (2) plus
  descriptions, (3) plus metrics. The difference between (1) and (3) is the catalog's value,
  in points of accuracy.
- **What is recorded per question:** right or wrong, the SQL it ran, queries per question,
  bytes scanned, tokens, latency and cost. Results go to `docs/agent-eval.md`, failures
  included, each with a one-line reason.

### D7. The model, the settings and the cost

**Decided (owner, 2026-12-08).**

**Recommendation: Claude Opus 5.5** (`anthropic.claude-opus-5-5` on Bedrock), adaptive
thinking, effort set explicitly (its default is `medium`), prompt caching on the system prompt
and tool definitions, which are the same for every question. Whether to also run the eval on a
cheaper model or a lower effort, to show the cost and accuracy trade-off, is the owner's call:
it adds a run per setting, and the numbers make a good chart.

**Cost (an estimate, to be replaced by measurement in slice 4):** a question that takes a few
tool calls might read 20,000-40,000 input tokens (the tool definitions, schema answers and query
results, re-sent each turn) and write 2,000-4,000. At Anthropic's first-party list price for
Opus 5.5, $4 per million input and $20 per million output (Claude API reference, read
2026-12-08), that is 30,000 × $4 / 1M + 3,000 × $20 / 1M = $0.18 a question, before caching.
Forty questions are about $7 a run, and the three-way ablation about $22. Bedrock prices
Claude separately; its rate for us-west-2 is read in slice 3. Athena adds cents: a few queries a
question at the 10 MB minimum. The $25 monthly budget covers the ablation once, not repeatedly,
so the harness prints its token spend as it goes and stops at a cap the owner sets.

### D8. A second vendor on the same evaluation: Snowflake and Cortex (optional)

The evaluation of D6 doesn't care who answers: truth, the answer key and the scoring are
vendor-neutral. That makes room for a second contestant, and the README's "Later" item names
the obvious one: Snowflake on the same Iceberg tables.

Options:

- **A. None.** Phase 4 ends with slice 4.
- **B. Snowflake reads gold, and Cortex Analyst answers the same questions,** on a Snowflake
  trial account, after slice 4. Snowflake reads `lhs_gold` through a catalog integration with
  the Glue catalog, under its own IAM role; D2's metrics are generated into the semantic model
  Cortex Analyst reads; and the harness gains a second backend that sends each question to
  Cortex Analyst and runs the SQL it returns. The result: "the same 40 questions, our agent on
  Bedrock against Cortex Analyst", with accuracy, cost and failures side by side.
- **C. Cortex in place of the Bedrock agent,** to save the evaluation's model cost on trial
  credits.

**Decided (owner, 2026-12-08).**

**Recommendation: B, as an optional last slice; not C.**

- C saves little, about $22 by D7's estimate, and costs more than it saves. A trial ends: the
  MotherDuck trial ended in the middle of phase 3, and its PII proof had to run in plain DuckDB
  instead (phase 3, "As built: slice 3"). An evaluation that can only run during a trial can't
  be rerun, which breaks the rebuild-anything promise of ADR 0012. And an evaluation of
  Snowflake's agent shows less of the owner's own work than one of an agent whose tools, role
  and guardrails are built here.
- B keeps the Bedrock agent as the reproducible baseline and adds the vendor comparison on top.
  The trial starts only when slice 4 is done, so its days are spent on the comparison, not on
  waiting for it. When the trial ends, the results page stays, dated, and the slice records
  what it would cost to keep a paid account.

**Access, the same pattern as MotherDuck (ADR 0027):** a new role, `lhs-snowflake`, trusted by
Snowflake's own AWS principal with the external ID Snowflake gives (the storage and catalog
integrations' documented set-up), so no key exists on our side. It reads Glue and S3 on
`lhs_gold` only, with ADR 0038's denies, so Snowflake, like every engine outside AWS, sees
masked PII only. Anything Snowflake-side (the account, its integrations, the semantic model)
is created from files in the repo, so it can be rebuilt on a new account.

**Cross-engine check:** the slice also adds Snowflake to the fingerprint (MotherDuck design),
so Snowflake's answers on gold are shown equal to Athena's and DuckDB's before Cortex is
scored on them.

Verify in slice 5, from Snowflake's current docs, before anything rests on it:

- what a trial account gives (credits, days) and what it can't do;
- whether trial accounts can use Cortex Analyst, and which models Cortex offers there (Claude
  included or not);
- that Snowflake can read Iceberg tables registered in the Glue catalog through a catalog
  integration, and with what limits (read-only, refresh, Iceberg format version 2);
- that the account can be created in AWS us-west-2, so reading S3 pays no cross-region
  transfer;
- how the trust between Snowflake's principal and `lhs-snowflake` is set up, and whether any
  step of it is manual (then it goes in the runbook).

## Terraform

All in `terraform/lakehouse` (disposable, ADR 0012), so `destroy` removes it:

- the `lhs-agent` role (trusted by the Identity Center admin role, like `lhs-dbt`) and its
  policy, written with `aws_iam_policy_document`, named resources only;
- the `lhs-agent` Athena workgroup with its scan cutoff and results prefix;
- for D1 B, if chosen: the glossary and forms, if Terraform or the API can make them;
- for D8 B (slice 5): the `lhs-snowflake` role, trusted by Snowflake's principal with its
  external ID, reading `lhs_gold` only.

Snowflake's own objects (integrations, database, role grants, the semantic model) are not AWS
resources. They live as SQL and YAML files in a new `snowflake/` folder, applied by a script,
so a new trial account can be rebuilt from the repo.

Possibly in `terraform/org` (never destroyed): a change to the region SCP, only if D3's check
finds cross-region inference needs one, and only with the owner's decision.

Bedrock model access is a console step for the owner (runbook), not Terraform.

## Build slices

1. **Metadata (mostly no AWS).** Every gold column described: a generator fills descriptions
   from `platforms.yml` notes where a gold column carries a spec column through, and the rest
   are written by hand; a test fails any undescribed gold column; ODCS files regenerate with the
   descriptions; `dbt docs generate` runs in CI and its site is kept as a build artifact. AWS:
   one `dev` build with `persist_docs`, comments checked in Glue and in a DuckDB read through
   the REST catalog. Done when: CI is green with the new test, Glue shows every gold comment on
   `dev`, and D1's verify items are answered in the as-built section.
2. **Metrics.** D2's verify items first; then six to eight metrics, each with a test against an
   independent query on `dev`. Done when: every metric's test passes, and the agent's metric
   tool can list them (a unit test, no AWS).
3. **The agent.** D3's verify items first (model access, region, the SCP question to the
   owner). Then `lhs-agent` and its workgroup (an apply, with the owner's OK), the `agent/`
   project with the MCP server and tests (no AWS, no model: fake Glue, fake Athena, the
   `run_query` checks), and a recorded demo session in Claude Code. Done when: D5's proof
   passes with every denial recorded, and the demo answers three showcase questions with the SQL
   it ran.
4. **The evaluation.** The question generator and answer key (under `lhs-reconcile`), the
   harness, the scoring, the ablation, `docs/agent-eval.md`, and the cost per question in
   `docs/cost.md`. Done when: the full set runs in all three ablation arms within the owner's
   spending cap; every number on the page has a source and a date; and the failures are
   explained.

5. **Snowflake and Cortex (optional, one trial).** D8's verify items first; then the trial
   account (the owner signs up: an account, terms and any payment details are the owner's),
   `lhs-snowflake` (an apply, with the owner's OK), the `snowflake/` set-up files, Snowflake
   in the cross-engine fingerprint, the semantic model generated from D2's metrics, and a
   Cortex backend in the harness. Done when: Snowflake's fingerprint equals Athena's on every
   gold table; Snowflake reads masked emails and is denied `lhs_gold_pii` and silver's PII
   tables, with the errors recorded; the full question set runs through Cortex Analyst, and
   `docs/agent-eval.md` compares both agents with sources and dates; and the slice records
   what ends with the trial and what a paid account would cost.

Slice 1 has no dependency on the others; 2 can run beside 1; 3 needs 1 (descriptions for
`describe_table`); 4 needs 3, and 2 for the third ablation arm. Slices 1 and 2 need the stack
up for their `dev` checks; 3 and 4 need it up throughout. Slice 5 needs 4 (the harness and
the answer key) and 2 (the metrics behind the semantic model), and the stack up while it runs.

## As built: slice 1 (2026-12-08)

**Done.** Every gold model and all 104 gold columns are described. `test_gold_docs.py` fails
CI on an undescribed column. One `dev` build with `persist_docs` put every comment in Glue. D1's
verify items are answered below, and two findings change what D1 promised (findings 2 and 3).
ADR 0042 records the decision.

- **Descriptions come from a new spec key, `description`, not from `notes`** (the owner's
  choice, 2026-12-08). Most notes describe how the simulator generates a value
  (`transactions.type`: "an outcome of params.refund_share, not a draw"). Only about 10 of the 44
  carried-through spec columns had a note a reader could use. `platforms.yml` now has a
  reader-facing `description` on those 44 columns; `notes` stay the simulator's. The
  simulator's config model accepts the key and ignores it (`sim validate`, the simulator's
  tests and `sim avro-schema --check` pass), and `contract_diff.py` ignores it (descriptions are
  not schema).
- **Generated through dbt doc blocks.** `dbt/scripts/gen_gold_docs.py` writes
  `models/gold/_spec_docs.md`: one block per described spec column, holding the description
  plus its accepted values where they fit in 255 characters (`business_entities.state`'s list
  doesn't). The 47 gold columns that carry a spec column through (renamed at most) refer to
  their block with `{{ doc("spec__<table>__<column>") }}` in `_gold.yml`. The other 57 are
  written by hand: 50 written in this slice and the 7 that were already there. Those are the
  keys, the measures, the masked columns and `is_unknown_member`. `gen_contracts.py` resolves
  the references, so the ODCS files carry the same text (no version change: descriptions are
  not schema, and `contract_diff.py` reports OK). CI's generated-file check reruns the generator.
- **The test** (`dbt/tests/test_gold_docs.py`, run in CI's dbt job): every gold model and column
  has a description once doc references are resolved; every description fits 255 characters;
  `_spec_docs.md` is up to date; every reference resolves, to a column of the spec column's name
  or its entity-prefixed rename (`card_type` for `cards.type`).
- **The docs site in CI, no credentials:** `dbt parse`, then
  `dbt docs generate --no-compile --empty-catalog`. Neither opens a connection (a plain
  `docs generate` compiles the models, and dbt-athena's compile looks up relations in Glue).
  `--empty-catalog` skips the catalog query, so the site shows the declared types, the
  descriptions and the lineage but no row counts. Kept as the `dbt-docs` artifact for 30 days
  (`actions/upload-artifact` v7.0.2, pinned by SHA).

**D1's verify items, answered:**

1. **dbt-athena 1.11.1 persists table and column comments on Iceberg tables: yes, to Glue.**
   `persist_docs_to_glue` runs after the build and calls `glue:UpdateTable` with the table
   description (also the `comment` parameter), each column's `Comment`, and the `meta` as
   parameters. On `dev` (2026-12-08, `--select path:models/gold`, deferred to prod silver so
   `lhs_silver_dev` stayed empty): 9 of 9 tables have a description and 104 of 104 columns a
   comment, read with `lhs-showcase-readonly`. Each column's `pii` class and each table's
   `contract_version` landed as Glue parameters too.
2. **The enforced contract and `contract_types_exact` still pass** with `persist_docs`: the
   build ran 9 models, 56 data tests and 2 unit tests, all passing. `persist_docs` runs after
   the CTAS and the contract check, and changes no column or type.
3. **Finding: Athena and DuckDB don't show the comments.** For an Iceberg table, both read the
   schema from the Iceberg metadata file, not from Glue's column list. dbt-athena writes only
   Glue's. Athena's `information_schema.columns` returned 0 comments of 104. DuckDB 1.5.6
   through the Glue Iceberg REST catalog also showed none. The current metadata file of
   `dim_user` has no `doc` on any field. So D1's line "every engine that reads Glue sees the
   same text" holds for readers of the Glue API (the console, `GetTable`, the agent's
   `describe_table` in slice 3) and the dbt manifest. It does not hold for SQL engines.
4. **Finding: an Athena schema change replaces Glue's comments.** A test on `dev` ran
   `ALTER TABLE lhs_gold_dev.dim_merchant CHANGE COLUMN mcc mcc string COMMENT '...'`. Athena
   wrote the comment into the Iceberg schema, and it showed up in `information_schema` and in
   DuckDB through the REST catalog. But Athena then rewrote Glue's column list from the Iceberg
   schema, which erased the other 5 persisted column comments and the table description. A
   `dbt run` of `dim_merchant` restored them, since gold is rebuilt on every run. This is how
   SQL engines could see the descriptions: a post-hook per gold model that sets every column's
   comment with `ALTER TABLE ... CHANGE COLUMN`, followed by `persist_docs` (dbt-athena runs it
   after post-hooks, so the table description returns too). It costs one Iceberg commit per
   column per build (104 a run, no data scanned). The owner chose to build it the same day: see
   "The Iceberg comments" below.
5. **B, Glue business metadata: not adopted, it stays the production answer.** Glossaries,
   terms and form types now have a Glue API (`CreateGlossary`, `CreateGlossaryTerm`,
   `AssociateGlossaryTerms` with column scope, generally available in November 2026 in 32
   Regions, us-west-2 among them). They cost little: reads at the Data Catalog request rate,
   which has a free tier, while writes and storage have none (Glue pricing page, read
   2026-12-08). But:
   - the pinned AWS provider (6.73) has no resource for them, only DataZone's glossary, which
     needs a domain (D1 C);
   - `GetTable` doesn't return them, only `GetAsset` and `SearchAssets`, so neither Athena nor
     the Iceberg REST catalog nor DuckDB shows them;
   - even `lhs-showcase-readonly` is denied `glue:ListGlossaries` (AWS's `ReadOnlyAccess`
     doesn't include the new actions yet);
   - the agent could read them only through a fifth tool, which D4 doesn't have.

   It would also mean turning on the catalog's asset discovery for the account, a standing
   setting outside Terraform. Visible only in the Glue console and through its own API: by
   D1's rule it stays the production answer, beside C.

**The Iceberg comments (2026-12-08, the owner's choice after finding 4).** Every gold model has
a post-hook, `iceberg_column_comments()` (`dbt/macros/iceberg_docs.sql`). For each described
column it runs `ALTER TABLE ... CHANGE COLUMN c c <type> COMMENT '...'` with the declared
type in Hive DDL spelling (`varchar` becomes `string`, `timestamp(6)` becomes `timestamp`); an
unknown type fails the build. `persist_docs` still runs, after the post-hooks, and restores
what Athena's rewrite of Glue's columns drops: the table description and the `pii` parameters.

- **On `dev`:** all 67 nodes pass. Glue and Athena's `information_schema` hold the exact
  rendered description on 104 of 104 columns, DuckDB 1.5.6 through the REST catalog shows a
  comment on 104 of 104, and Glue keeps all 9 table descriptions and all 6 `pii` parameters.
  The gold build took 205 s, against 98 s without the hook. The hook adds no Athena data scan.
  The daily run needs a new task image (`scripts/image_push.sh`) to pick it up.
- **Quoting in Athena's DDL:** a quote is escaped with a backslash. A doubled quote sends the
  statement to the Trino parser, which rejects `CHANGE COLUMN`.
- **No `;` in a column description.** Athena refuses a query whose text has a bare `;` before
  more text, even inside a literal, and `\;` keeps its backslash. `\u003B` decoded to `;` when
  sent with boto3, but stayed literal (`\u003B` in the Iceberg doc) when dbt-athena sent the
  same text; the cause is not known. So the 22 descriptions that had one were reworded, the
  macro fails the build on a `;`, and `test_gold_docs.py` fails first.
- **No table comment in Iceberg:** Athena refuses `comment` as an Iceberg table property, so
  the table description lives in Glue only. Athena and DuckDB show column comments but not the
  table's.

## As built: slice 2 (2026-12-08)

**Done.** Ten MetricFlow metrics are defined in `dbt/models/semantic/_metrics.yml`. Each passes
its independent check on `dev`, and `tests/test_metrics.py` lists them without AWS. Recorded in
[ADR 0043](adr/0043-metrics-are-defined-once-in-dbt-with-metricflow.md).

1. **D2's verify items, answered from the packages (2026-12-08): B.**
   - *Licence:* `metricflow` 0.214.0 and `dbt-metricflow` 0.16.0 (PyPI, released 2026-11-16)
     declare `License-Expression: Apache-2.0`, and their wheels ship the Apache 2.0 text.
   - *Athena:* MetricFlow has its own Athena renderer (`metricflow/sql/render/athena.py`,
     `AthenaSqlPlanRenderer`, a subclass of the Trino renderer that adds `timestamp` literals in
     `BETWEEN`), and `dbt-metricflow` maps the adapter type `athena` to it. `mf query`
     compiled and ran simple, ratio and joined metrics on Athena engine v3, first on prod gold
     (read-only) and then on `dev`.
   - *The catch:* `dbt-metricflow`'s `[dbt-athena]` extra pins `dbt-athena-community<1.10`, so
     we install it without the extra. It needs only `dbt-core>=1.11,<1.13`, which our
     `dbt-athena` 1.11.1 serves. `uv.lock` gained packages and changed no version.
2. **Ten metrics, not seven.** D2's seven (spend, refunds, refund rate, transaction count,
   average ticket, budget utilization, active cards) need three more, because a MetricFlow
   ratio's parts must be metrics: purchases (for refund rate and average ticket), plus budget
   spend and budget amount (for budget utilization). All ten are meaningful questions on their
   own. D2's "six to eight" is exceeded by the parts only.
3. **"Spend" is the marts' meaning:** approved, that is not canceled (pending and cleared
   alike), purchases less approved refunds; `approved_spend - refunded_amount` in
   `mart_account_monthly_spend`. The design's "settled purchases" above was loose wording: the
   mart counts pending purchases too, and so does the metric.
4. **Four semantic models:** `fct_transactions` (spend, purchases, refunds, counts), `dim_card`
   (active cards), `mart_budget_period_spend` (budget metrics; its primary entity is
   `budget_key || '/' || period_start`, since MetricFlow has no composite keys) and
   `dim_account` (dimensions only: industry, state, size band, status). `dim_user` is in none,
   so no metric groups by a person (ADR 0038).
5. **A time spine is required:** `dbt parse` refuses semantic models without one. It is
   `metricflow_time_spine`, a view in `lhs_staging` (2020-2030). No current metric reads it:
   none is cumulative, offset or gap-filled. It isn't built on `dev` yet; the next full dev
   build creates it.
6. **The checks** (`dbt/metric_checks/<metric>.sql`, `scripts/check_metrics.py`) run each
   metric through `mf query` and an independent query through `dbt show`, and compare them
   group by group. The spend family is checked against `mart_account_monthly_spend`, the budget
   metrics against `fct_transactions` with `dim_budget` (re-deriving the periods with the
   `budget_period_start` macro), and active cards against silver's `cards`. Result on `dev`,
   2026-12-08: 10 of 10 pass (84 months, 13 categories, 4 period types, 2 card types). MetricFlow
   also keeps the unknown member's group, at zero.
   Slice 1 had built only gold on `dev` (deferred to prod), so `--state` defers the checks the
   same way and silver came from prod.
7. **For the agent's `list_metrics`:** `scripts/metrics_catalog.py` reads dbt's
   `semantic_manifest.json` (from `dbt parse`, no AWS) and returns, per metric: its description,
   gold model, measures with aggregation and SQL, a ratio's formula, time dimension, and the
   dimensions as `mf query --group-by` names them. The pytest runs `dbt parse` itself, so
   CI also fails on an invalid semantic model, since parse runs MetricFlow's validation.
8. **Limits:** `mf` always reads `target/semantic_manifest.json` and the profile's default
   target, so the checks run on `dev` only. A metric's meaning is a contract: changing it needs
   an ADR, as a column's meaning does (ADR 0040).

## ADRs (to write as the slices land)

- 0042: gold's descriptions are generated where they can be and required everywhere; dbt
  persists them to Glue (D1).
- 0043: metrics are defined once, in dbt (D2).
- 0044: the agent reaches Claude through Amazon Bedrock under IAM, with no keys (D3).
- 0045: the agent's tools are an MCP server of our own, run locally under a read-only role on
  masked gold (D4, D5).
- 0046: the agent is evaluated against truth, with the answer key computed only under
  `lhs-reconcile` (D6).
- 0047, if slice 5 is built: Snowflake reads masked gold through the Glue catalog under its own
  role, and Cortex Analyst is scored on the same evaluation (D8).

## Out of scope for this phase

- A chat UI, a public endpoint, or users other than the owner (C in D4 is the production
  answer).
- Write actions, scheduled agents, or the agent in Airflow.
- RAG over the repo's documents, fine-tuning, embeddings.
- A SageMaker Catalog domain or a self-hosted catalog (D1 C and D).
- Databricks, and Snowflake beyond slice 5 (a paid account, other Snowflake features): the
  "Later" item.

## Decisions for the owner

All accepted by the owner on 2026-12-08.

1. D1: dbt descriptions persisted to Glue (A); Glue business metadata (B) only if slice 1 finds
   it visible and cheap.
2. D2: MetricFlow if it compiles for Athena, else metric definitions in dbt `meta`.
3. D3: Amazon Bedrock under IAM; Claude Platform on AWS if a missing feature forces it; no API
   keys.
4. D4: our own MCP server plus a harness on the same tools, run locally.
5. D5: `lhs-agent`, read-only on masked gold, its own workgroup with a scan cutoff.
6. D6: questions from truth, the key under `lhs-reconcile`, rule-based scoring, the three-arm
   ablation.
7. D7: Claude Opus 5.5 with explicit effort and caching; whether to add a cheaper comparison
   run, and the spending cap for slice 4.
8. D8: Snowflake and Cortex Analyst as an optional slice 5 on a trial, started only after
   slice 4, scored by the same harness; not in place of the Bedrock agent.

## Sources (read 2026-12-08)

- Amazon SageMaker AI docs, "Organize assets with business metadata" and "Terminology and
  concepts": glossary terms and metadata forms stored in the Glue Data Catalog.
- AWS News Blog, "New business metadata features in Amazon SageMaker Catalog".
- AWS What's New (September 2026), "Amazon Bedrock expands Claude models in-region support in
  the UK (London)": Claude Opus 5.5 on Bedrock. Its us-west-2 availability is verified in
  slice 3.
- Anthropic's Claude API reference (the claude-api skill bundled with Claude Code, cached
  2026-11-03): model IDs and list prices, platform feature availability (Bedrock, Claude
  Platform on AWS), the Bedrock and AWS clients.
- This repo: `dbt/models/gold/_gold.yml` (descriptions counted), ADRs 0009, 0017, 0024, 0036-0038.
