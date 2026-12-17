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

## As built: slice 3 (2026-12-08)

**Built and proved; model calls waiting on AWS.** `lhs-agent`, its workgroup and the SCP
exemption are applied. The MCP server works in Claude Code. D5's proof passes with every denial
recorded below. The demo ([agent-demo.md](agent-demo.md)) answered three questions with their
SQL. Recorded in
[ADR 0044](adr/0044-the-agent-reaches-claude-through-bedrock-under-iam-with-no-keys.md) and
[ADR 0045](adr/0045-the-agent-tools-are-our-own-mcp-server-run-locally-read-only-on-masked-gold.md).

AWS declined this account any quota for Opus 5.5 (finding 7), so the agent's model is now
Claude Sonnet 4.6, by the owner's decision (finding 8, D7 as built). Its first agent call
answered correctly for $0.05 (finding 9).

**D3's verify items, answered before anything rests on them** (AWS docs through the read-only
AWS MCP server, and the AWS Price List API with `lhs-showcase-readonly`, 2026-12-08):

1. **Opus 5.5 is not served in-Region in us-west-2.** Its Bedrock model card: "In-Region
   inference with the bare model ID is available in `eu-west-2` (London) only. From any other
   Region, use a geo or global inference profile ID." From us-west-2 that is
   `us.anthropic.claude-opus-5-5` (routes to us-east-1, us-east-2 and us-west-2) or
   `global.anthropic.claude-opus-5-5` (any commercial Region). The `bedrock-mantle` endpoint,
   which the SDK's `AnthropicBedrockMantle` client uses, is offered only in us-east-1,
   ap-southeast-4 and us-gov-west-1, so the agent uses `AnthropicBedrock` on `bedrock-runtime`
   (which AWS recommends for new applications anyway). Explicit prompt caching works there
   (at least 512 tokens per checkpoint, at most 4); `tool_choice` takes `auto` and `none` only.
2. **The region SCP blocks the US profile.** For a geographic profile Bedrock authorizes the
   profile in the source Region and the foundation model in every destination Region; an SCP
   that denies a destination Region fails the whole request ("Geographic cross-Region
   inference", SCP requirements). `lhs-deny-other-regions` denies everything outside us-west-2.
   The narrowest change AWS documents: keep the deny, and exempt evaluations that carry
   `bedrock:InferenceProfileArn` equal to our one profile (`ArnNotLike`). Nothing else carries
   that key, so every other request outside us-west-2 is still denied, and the call itself must
   still be made in us-west-2. In `terraform/org/organization.tf`: 0 to add, 1 to change (the
   SCP), 0 to destroy. **Approved by the owner and applied, 2026-12-08.** The global
   profile would also need `aws:RequestedRegion = unspecified` (or the same exemption) and
   would route outside the US; not proposed.
3. **Price, us-west-2, Standard tier, per million tokens** (Price List,
   `AmazonBedrockFoundationModels`, "Claude Opus 5.5 (Amazon Bedrock Edition)"): through the
   US profile, input $4.40, output $22.00, cache write $5.50 (5 minutes) or $8.80 (1 hour),
   cache read $0.22. Through the global profile $4.00 / $20.00 / $5.00 / $8.00 / $0.20, which
   equals Anthropic's first-party price; the geographic profile costs 10% more. D7's estimate
   ($0.18 a question before caching) becomes about $0.20 at the US profile's rates. The model is
   billed through AWS Marketplace, so Cost Explorer shows it under the provider, not Bedrock.
4. **No use-case form.** Anthropic's first-time-use form applies to models before Claude Opus
   4.7. Instead, the first invocation in the account starts an AWS Marketplace subscription
   (product `prod-e5xo6z26ie45g`), which needs `aws-marketplace:Subscribe`,
   `ViewSubscriptions` and `Unsubscribe` on the caller and a valid payment method; after that
   every role in the account can invoke without them. So `lhs-agent` gets no Marketplace
   permission, and the owner makes the first call once, as admin (runbook). The subscription is
   account-level and survives `destroy`.
5. **D4 D, an AWS-published MCP server: not adopted.** The closest is awslabs'
   `aws-dataprocessing-mcp-server` (0.1.28). Running a query needs `--allow-write` and reading
   its rows needs `--allow-sensitive-data-access`; with both, the same server also creates and
   deletes workgroups, data catalogs and saved queries (IAM would refuse them, but the tools
   are offered to the model), it has no row cap, and it knows nothing of the dbt manifest or the
   metrics. Its read-only check (SELECT, WITH, SHOW, DESCRIBE, EXPLAIN) is close to ours. It
   stays the answer for general Athena work, as AWS's own MCP server is for account questions.

**Built:**

- **`terraform/lakehouse/agent.tf`:** `lhs-agent` and its policy, plus the `lhs-agent` workgroup
  (in `silver_gold.tf`). Applied with the owner's OK: 3 to add, 6 to change, 0 to destroy. The
  changes were the 4 role policies whose documents read the workgroup map, re-read with the same
  content, and the two uploaded copies of the spec, stale since slice 1's `description` key. The
  next plan was empty.
- **The `agent/` project:** the four tools, the MCP server, the Bedrock client, `agent proof`,
  and 41 tests with fake Glue, fake Athena and no model. CI runs them (`agent` in the matrix).
  `.mcp.json` at the repo root starts the server for Claude Code. The `lhs-agent` profile is in
  the runbook (step 12), and `agent/README.md` lists the commands.

- **Descriptions come from the dbt manifest, types from Glue.** Prod `lhs_gold` in Glue has no
  table or column descriptions yet (it predates slice 1's `persist_docs`; the next prod build
  from a new image writes them), so `describe_table` takes dbt's text and falls back to Glue's.
  Either way it is the same text (ADR 0042).
- **`list_metrics` imports slice 2's `dbt/scripts/metrics_catalog.py`** by path and calls its
  `load_metrics`; nothing is copied.
- **Ablation switches for slice 4:** `ToolConfig(descriptions, metrics)` drops descriptions,
  keys and `pii` classes (arm 1: names and types only) and the metrics tool.

**More findings:**

6. **The scan cutoff is 200 MiB, set from measurement** (`agent proof --measure`, 2026-12-08).
   A full read of every column, as `lhs-agent`, scanned:

   | Table | Bytes |
   | --- | --- |
   | `fct_transactions` | 53,335,843 |
   | `mart_account_monthly_spend` | 1,163,336 |
   | `mart_budget_period_spend` | 388,657 |
   | `dim_card` | 175,016 |
   | `dim_merchant` | 157,088 |
   | `dim_budget` | 143,884 |
   | `bridge_account_user` | 134,733 |
   | `dim_account` | 85,072 |
   | `dim_user` | 80,986 |

   All nine tables together are 55.7 MB. The workgroup's cutoff is 209,715,200 bytes, about 4×
   the largest table, which leaves room for joins and stops a runaway query. It started at 1 GB.
   The change was a second apply with the owner's OK; Terraform reported 1 changed. Lesson: a
   probe written as `count(*)` over a `UNION ALL` of single-row aggregates scanned 0 bytes,
   because Athena's optimizer answered it without reading data. The probe sums column counts
   instead.
7. **The account's Bedrock quota for Opus 5.5 is 0.** The first call, as admin, did not start
   the Marketplace subscription that finding 4 expected: the model's `agreementAvailability`
   stayed `NOT_AVAILABLE`. The agreement was created explicitly, as admin
   (`list-foundation-model-agreement-offers`, then `create-foundation-model-agreement`), and it
   is now `AVAILABLE`. The call still fails, as admin and as `lhs-agent`, with
   `AccessDeniedException: anthropic.claude-opus-5-5 is not available for this account`.
   Service Quotas show why. The applied value for "Cross-region model inference tokens per
   minute for Anthropic Claude Opus 5.5" (L-A4430697) is 0, and so is the global one
   (L-A103A344), against an AWS default of 30,000,000. Every Claude model from Opus 4.7 on is
   at 0 in this account. Older models have quotas: Sonnet 4.6 6M, Opus 4.6 3M, Haiku 4.5 5M. AWS's
   knowledge center calls this an account-level restriction and says to contact AWS Support.
   The owner asked for the increase (30M, the default) through Service Quotas, which opened a
   Support case. AWS declined it the same day. Model access "may depend on factors such as
   regional availability, account history, and usage patterns", and is "subject to change
   automatically as time passes".
8. **D7 as built: the agent's model is Claude Sonnet 4.6** (`us.anthropic.claude-sonnet-4-6`),
   the owner's decision on 2026-12-08 after the refusal. Opus 4.6 (3M tokens per minute) and
   Sonnet 4.6 (6M) were the strongest models with quota. Prices per million tokens through the
   US profile:

   | Model | Input | Output | Cache write (5 min) | Cache read |
   | --- | --- | --- | --- | --- |
   | Sonnet 4.6 | $3.30 | $16.50 | $4.125 | $0.33 |
   | Opus 4.6 | $5.50 | $27.50 | | |

   Opus 4.6 costs more than Opus 5.5 would have. Sonnet 4.6 fits slice 4's 40 questions in
   three arms inside the $25 budget (about $0.15 a question before caching, by D7's token
   estimate). It needs no code change:
   - adaptive thinking and explicit effort work (its default effort is `high`, and the agent
     sets `high`);
   - its minimum cacheable prompt is 1,024 tokens.

   Opus 5.5 stays in both grants, so moving back when AWS allows it is one line in
   `agent/src/lhs_agent/config.py`. Two applies, each with the owner's OK, each 0 to add,
   1 to change, 0 to destroy:
   - `terraform/org`: the SCP exemption lists both US profiles;
   - `terraform/lakehouse`: `lhs-agent` may invoke both profiles, and each model only through
     them.

   Models before Opus 4.7 still need Anthropic's use-case form. The console no longer has the
   Playground that showed it, and the Workbench ran prompts without it. But the API refused
   twice:
   - `create-foundation-model-agreement` with "You have not filled out the request form";
   - `InvokeModel` with a 404, "Model use case details have not been submitted for this
     account".

   The form went in through `PutUseCaseForModelAccess`, as admin, with the owner's answers. The
   agreement went from `PENDING` to `AVAILABLE` in about a minute. The first call still got the
   404, and a call about two minutes later succeeded (runbook, step 12).
9. **The first agent call on Bedrock** (2026-12-08, `uv run agent ask`, as `lhs-agent`). The
   question was "How many active cards are there, by card type?". The agent:
   - used the `active_cards` metric's definition, excluding the unknown member;
   - ran one query on `dim_card` (1,028 bytes);
   - answered virtual 1,018 and physical 144, which an independent query matched.

   It made 4 model requests in 16 s. Tokens: 9,960 input, 1,174 cache write, 3,522 cache read
   (the cached system prompt and tools, read on each later request), 746 output. Cost: $0.0512
   at Bedrock's list price. The conversation itself (tool results) is not cached, so it is most
   of the input; a cache breakpoint on the messages is a lever for slice 4.

**D5's proof** (`uv run agent proof`, as `lhs-agent`, 2026-12-08). Every check passed:

- **`dim_user`:** `run_query` returned 2,196 emails, 0 unmasked (e.g. `b***@atkinsconstruction.com`).
- **Silver, `lhs_stream` and `lhs_gold_dev`:** reads of silver's four PII tables
  (`business_entities`, `users` and their `_versions`), plus `lhs_silver.transactions`,
  `lhs_stream.transaction_events` and `lhs_gold_dev.dim_user`, were denied at the database,
  before any table: "Insufficient permissions to execute the query. User:
  arn:aws:sts::…:assumed-role/lhs-agent/… is not authorized to perform: glue:GetDatabase on
  resource: arn:aws:glue:us-west-2:…:database/lhs_silver because no identity-based policy allows
  the glue:GetDatabase action".
- **`lhs_gold_pii`, truth and the reconcile copies:** reads of `dim_user_pii`,
  `dim_business_entity_pii`, `lhs_truth.users`, `lhs_truth.transactions` and
  `lhs_reconcile.truth_users` were denied: "… not authorized to perform: glue:GetDatabase on
  resource: …:database/lhs_gold_pii with an explicit deny in an identity-based policy" (and the
  same for `lhs_truth` and `lhs_reconcile`).
- **CTAS:** through `run_query`, it was refused before Athena ("only a SELECT (or WITH ...
  SELECT) query is allowed"). Sent to Athena directly as `lhs-agent`: "… not authorized to
  perform: glue:CreateTable on resource: arn:aws:glue:us-west-2:…:catalog because no
  identity-based policy allows the glue:CreateTable action". Athena added that files may be
  left under `ops/athena/agent/`; the ops bucket expires `athena/` after 7 days.
- **Scan cutoff:** reading `fct_transactions` five times (about 266.7 MB against the
  209,715,200-byte cutoff) failed with "Bytes scanned limit was exceeded".
- **The policy simulator agreed on 27 cases** (first recorded as 29, a miscount; the rerun prints
  27):
  - silver's PII tables and files, `lhs_gold_pii`, truth's tables and bucket, and the
    reconcile copies: explicit deny;
  - `lhs_silver.transactions`, `lhs_gold_dev`, any Glue create or update and any S3 put in
    gold: implicit deny;
  - gold's tables and files, and both Bedrock actions on the profile: allowed;
  - the foundation model, with the profile's ARN, in us-east-1, us-east-2 and us-west-2:
    allowed, which shows the SCP exemption and the role's grant;
  - a direct foundation-model call and any other model: implicit deny.

**The demo** ([agent-demo.md](agent-demo.md)): a fresh Claude Code session in this repo used
only the `lhs-agent` MCP tools to answer three questions:

- spend per month, June to November 2026, by slice 2's `spend` metric;
- the top three merchant categories in November with their shares (professional services
  21.08%, air travel 17.90%, lodging 13.97%);
- budgets over their limit in their most recent complete period (none, by period type).

It made 5 `run_query` calls, scanning 3.9 MB in all, and gave its SQL for each answer. The model
was Claude Code's own, not Bedrock, because of finding 7. Athena cost under a tenth of a cent.

Along the way it noticed six open budget periods over their limit, each with pending spend.
That is a question for the simulator's budget rule, and is left as a follow-up.

**Review fixes (2026-12-08):**
- **The system prompt now depends on the arm (D6).** It had named the metrics and repeated
  catalog facts in every arm: the unknown member, money and time types, and the masking
  formats. That handed arms 1 and 2 part of what they are meant to lack. Now
  `prompt.system_prompt(ToolConfig)` adds:
  - the catalog facts only when descriptions are on;
  - the metric names and `list_metrics` only when metrics are on.

  The safety rules hold in every arm, including that personal data is masked and must not be
  worked around. A test checks each arm's prompt for the other arms' words. Arm 1's prompt and
  tools may fall below Sonnet 4.6's 1,024-token minimum for caching. That costs a little more,
  and doesn't change the score.
- **The proof's checks need the right refusal.** A read or the direct CTAS passes only on "not
  authorized to perform". The cutoff check passes only on "Bytes scanned limit was exceeded".
  The tool's CTAS check passes only on its own refusal. A missing table, a syntax error or a
  timeout now fails the proof. Before, any failure passed. Rerun with these checks the same day: all 43 OK. That
  needed adaptive retries on IAM's policy simulator, which throttled after 13 calls.
- **`describe_table`'s `unique_keys` is a list of column lists.** It now includes each mart's
  grain from its `unique_combination` test.
- **Wording:** the role description and the profile output now name two models. That needs
  an apply: 0 to add, 1 to change (the role's description), 0 to destroy.

## As built: slice 4 (2026-12-09)

**Built and run; results in [agent-eval.md](agent-eval.md).** Recorded in
[ADR 0046](adr/0046-the-agent-is-evaluated-against-truth-with-the-key-computed-only-under-lhs-reconcile.md).
Arm 1 33/40, arm 2 33/40, arm 3 38/40 (and 38/40 at effort low), $7.45 in all of the owner's
$15 cap.

**Built:**

- **`agent/src/lhs_agent/eval/`:** templates (21, three bands plus two behaviour questions),
  the key (`agent eval key`, which refuses any role but `lhs-reconcile`), rule scoring, Claude's
  grader for the behaviour rubric, the harness (arms, ledger, cap, resume) and the report.
  Tests use fake runners and a fake model, no network.
- **No new infrastructure.** `lhs-reconcile` already reads the truth copies and gold; the key
  lives in `agent/eval-out/`, gitignored, on the owner's machine. D6's "where `lhs-agent` can't
  read it" is met by keeping the key out of AWS. The truth-side query results it was computed
  from sit in `lhs-reconcile`'s Athena results prefix for 7 days, which `lhs-agent`'s policy
  doesn't reach.

**Findings:**

1. **D6's own example question was not askable.** "Top merchant categories" reaches a
   transaction through `transactions.merchant_id`, which keeps residual nulls. The template is
   dropped by rule (residuals read from `platforms.yml` through `gen_silver_yml.py`), and
   `top_mcc_for_sector` asks the same kind of question on the transaction's own MCC.
2. **Truth equalled gold on every draw.** One draw was redrawn for a tie (`busiest_day`, April
   2026), none for a mismatch.
3. **The metrics are what the catalog adds** (+12.5 points, all in band 3). Descriptions alone
   made the agent more direct (1.0 queries a question against 1.8) without changing the score.
4. **Effort low matched effort high at 26% less cost.** Low is the setting to use.
5. **Two gaps the catalog can't close:** Athena keeps scale 2 on `decimal / decimal` (three
   misses across arms), and Sonnet 4.6 doesn't treat "biggest" as ambiguous despite the
   prompt's rule. The first is fixed: a "cast to double before dividing" line in every arm's
   prompt, measured on a fresh key (seed 47, 2026-12-09). Arm 3 at low effort scored 39/40,
   every rate question right, for $1.56; the one miss was the ambiguous question
   ([agent-eval.md](agent-eval.md), "Rerun with the decimal rule").
6. **Caching only reached arm 3:** arms 1 and 2's prompt and tools sit under the 1,024-token
   minimum, as slice 3's review predicted. Cents, not points.
7. **D7's estimate was high:** $0.04-0.05 a question against $0.18 (estimated at Opus's price,
   before the switch to Sonnet). A question read about 10,000 input tokens and wrote about
   1,000, against D7's 20,000-40,000 and 2,000-4,000: questions took fewer turns than assumed.
8. **The daily schedule was paused for the run** (an apply, with the owner's OK): a scheduled
   run would have rebuilt gold under the key. The harness's fingerprint check refuses to start
   or resume on changed gold, but can't catch a change in the middle of a run.

## As built: slice 5 (2026-12-09)

**Done.** Snowflake's fingerprint equals Athena's on all nine gold tables. The PII proof passes
with every refusal recorded. All 40 questions ran through Cortex Analyst: 31/40, against our
agent's 39/40 on the same key, with the same model on both sides. The results are in
[agent-eval.md](agent-eval.md), and the decision in
[ADR 0047](adr/0047-snowflake-reads-masked-gold-through-glue-and-cortex-analyst-is-scored-on-the-same-evaluation.md).

**D8's verify items, answered from Snowflake's docs before anything rests on them** (read
2026-12-08; the sources are listed under "Sources" below). Two answers put a condition on the
slice (items 2 and 3); none changes D8's decision.

1. **What a trial gives: 30 days and $400 of free usage**, whichever runs out first. The sign-up
   page offers "a 30-day trial with $400 in free credits"; the trial page says sign-up needs "a
   valid email address; no payment information". The edition, cloud and region are chosen at
   sign-up; the form defaults to Enterprise Edition on AWS US East (Ohio), so the region must
   be changed. Not available on a trial: external network access, hybrid tables, outbound
   private connectivity, Openflow and Duo MFA; none is needed here. When the trial ends the
   account is suspended: sign-in still works, but no warehouse, query or load runs, and unused
   credit expires. If the credit runs out first, the account needs an upgrade to continue.
   Cancelling is a request to Snowflake Support. The page doesn't say how long a suspended
   account's data is kept; ours is only a catalog link and a semantic view, rebuilt from
   `snowflake/` on a new account.
2. **Cortex Analyst on a trial: yes, once a credit card is on the account.** "AI features are
   disabled by default on self-service trial accounts. To enable them, add a credit card to
   the account. Adding a credit card doesn't upgrade the trial to a paid account or end the
   trial period." AI usage then draws on the $400. The card is the owner's step, like every
   payment detail (D8). Without it the slice stops after the fingerprint and the PII proof.
3. **Which model answers: Claude Sonnet 4.6 first, chosen by Snowflake, through cross-region
   inference.** Cortex Analyst picks the highest-ranked model the role can reach: Claude Sonnet
   4.6, then Sonnet 4.5, OpenAI GPT 4.1, Arctic Text2SQL R1.5, then Mistral Large 2 with Llama
   3.1 70B. "You cannot choose a model directly." Cortex Analyst itself is native in AWS
   us-west-2, but no Anthropic model runs natively in a US region. Snowflake lists Sonnet 4.6
   and 4.5 under "AWS US (Cross-Region)" only. The routing is the account parameter
   `CORTEX_ENABLED_CROSS_REGION`; new organizations since 2026-03-09 default to `ANY_REGION`.
   The set-up script sets it to `AWS_US`, the same US-only boundary as our Bedrock profile
   (slice 3, finding 2). Each response names its models (`response_metadata.model_names`), and
   the harness records them. **So the comparison likely runs one model in two systems**: our
   tools, prompt and metrics on Bedrock, against Snowflake's semantic view and text-to-SQL
   prompt, both on Sonnet 4.6. That is a cleaner test of the systems than D8 assumed, and the
   page will say which model each answer came from.
4. **Cost of a question: about $0.20 on Enterprise, against our agent's $0.039.** Cortex
   Analyst bills "67 Platform Credits per 1,000 messages" through its API, and only HTTP 200
   responses count (Snowflake Service Consumption Table, effective 2026-12-07). On-demand
   credits in AWS US West (Oregon) cost $2.00 (Standard) or $3.00 (Enterprise), so $0.134 or
   $0.201 a message. Running the returned SQL adds warehouse time: an X-Small warehouse uses 1
   credit an hour, billed per second after the first minute. The 40 questions come to about
   2.7 credits for the messages plus a few minutes of warehouse: under $10 of the $400.
   (Correction, 2026-12-16: `LHS_WH` turned out to be an adaptive warehouse, billed per query with no per-resume minimum; [cost](cost.md#3c-what-does-the-gcp-path-cost-phase-5), "Correction".)
5. **Reading Iceberg tables from Glue: yes, two ways, and writes are possible unless turned
   off.**
   - **The integration:** `CREATE CATALOG INTEGRATION ... CATALOG_SOURCE = GLUE` (the Glue API)
     or `CATALOG_SOURCE = ICEBERG_REST` against Glue's Iceberg REST endpoint with SigV4. Both
     take a role ARN in `REST_AUTHENTICATION`.
   - **The data files:** with Glue, Snowflake reads them through an external volume on the
     same role, unless Lake Formation vends credentials (`ACCESS_DELEGATION_MODE =
     VENDED_CREDENTIALS`). We use the volume: gold isn't under Lake Formation (ADR 0039 keeps
     it to `lhs_gold_pii`).
   - **A catalog-linked database** (`CREATE DATABASE ... LINKED_CATALOG = (...)`) finds the
     namespaces and tables itself, every `SYNC_INTERVAL_SECONDS` (default 30). It works with
     both integrations, and `ALLOWED_NAMESPACES` limits it to `lhs_gold`. dbt rebuilds every
     gold table on each daily run, and a catalog-linked database picks up the new metadata
     without a `CREATE ICEBERG TABLE` per table. Glue names must be lowercase and
     double-quoted in Snowflake.
   - **Writes:** Snowflake writes to externally managed tables by default
     (`ALLOWED_WRITE_OPERATIONS` defaults to `ALL`, and `ALLOW_WRITES` to true on a volume).
     The set-up sets `ALLOWED_WRITE_OPERATIONS = NONE` and `ALLOW_WRITES = FALSE`. IAM is the
     guarantee anyway: `lhs-snowflake` gets no Glue or S3 write.
   - **Format and types:** Iceberg v1, v2 and v3 are read. On v2, position deletes are read but
     equality deletes are not. Gold is v2 and rebuilt by CTAS, so it has neither. Types map
     `decimal(18,2)` to `NUMBER(18,2)`, `timestamp` to `TIMESTAMP_NTZ(6)` and `string` to
     `VARCHAR`, so the fingerprint can compare values exactly.
   - **Refresh cost:** auto-refresh and sync bill as Snowflake-managed compute, with no
     per-file charge for Iceberg. They stop when the trial ends.
6. **The account in AWS us-west-2: possible, but not as built.** "US West (Oregon)" is a
   Snowflake region (`aws_us_west_2`), and nothing restricts where a trial account goes.
   Snowflake reads S3 cross-region too, and our account then pays the transfer. **As built:**
   the sign-up didn't offer a choice and put the account in AWS us-east-2 (Ohio). The owner kept
   it (2026-12-09): all of gold is about 56 MB, so the transfer costs cents. Credit prices are
   the same in both regions.
7. **The trust, and what is manual.** The order is: create the integration and the volume,
   `DESCRIBE` them, then write the role's trust policy.
   - `DESCRIBE CATALOG INTEGRATION` gives Snowflake's IAM user (`GLUE_AWS_IAM_USER_ARN`) and an
     external ID that Snowflake generates (`SIGV4_EXTERNAL_ID`). The ID changes if the
     integration is recreated.
   - The external volume takes an external ID we choose (`STORAGE_AWS_EXTERNAL_ID`), so it
     survives recreating the volume. `DESCRIBE EXTERNAL VOLUME` gives its IAM user
     (`STORAGE_AWS_IAM_USER_ARN`). **As built:** the REST integration takes our own ID too
     (`SIGV4_EXTERNAL_ID`, in the `CREATE CATALOG INTEGRATION` reference), so both carry one ID of
     ours, and both name the same Snowflake IAM user.
   - So `lhs-snowflake`'s trust takes those values as Terraform variables in the owner's
     `terraform.tfvars`, not git. A new account means new values and an apply.
   - Manual, for the runbook: the sign-up, the credit card, and the first `snowflake/` run.
     The run creates the integration and volume and prints the values for `terraform.tfvars`.
     The apply follows, with the owner's OK. Snowflake's own read needs both halves, so the
     integration exists before the role trusts it, and the first `SHOW` in the linked database
     fails until the apply.
   - Read permissions, from the docs: Glue `GetCatalog`, `GetDatabase(s)`, `GetTable(s)`. S3
     `GetObject`, `GetObjectVersion`, `ListBucket` and `GetBucketLocation`.
8. **Cortex Analyst's interface:** `POST /api/v2/cortex/analyst/message` with the question and
   a `semantic_view` (or a YAML semantic model, kept for compatibility; semantic views are now
   recommended). It returns text and SQL but doesn't run the SQL: the caller runs it on a
   warehouse, as D8 planned. It authenticates with OAuth, a key pair (JWT), a programmatic
   access token, or workload identity federation. Snowflake also recommends moving to Cortex
   Agents, which bill by token. The Analyst API is the one that matches D8 (one question in,
   SQL out) and the one with a per-message price.

**Built (2026-12-09):**

- **The owner's steps:** the trial sign-up (Enterprise, AWS us-east-2, kept), the credit card
  that turns on AI features, and the public key on their own user. They are in
  `snowflake/README.md`.
- **`terraform/lakehouse/snowflake.tf`:** `lhs-snowflake`, its trust from `snowflake_trust` in
  `terraform.tfvars` (one Snowflake IAM user, one external ID of ours), and its read policy.
  Applied with the owner's OK: 2 to add, 0 to change, 0 to destroy. The next plan was empty.
- **`snowflake/`:**
  - `sql/` and `sf setup trust | objects`: the volume, the integration, the catalog-linked
    database `LHS` (`lhs_gold` only, no writes), the warehouse `LHS_WH`, the role
    `LHS_ANALYST`, and the service user `LHS_CORTEX` (key pair);
  - `sf semantic`: the semantic view, generated from dbt, with a CI check;
  - `sf check`, `sf pii`, and `sf eval`, the harness's Cortex backend.
  - 30 tests, no network. CI runs them after a `dbt parse`.
- **Shared code, not copied:**
  - Snowflake's fingerprint forms sit beside Athena's and DuckDB's in `lhs_md/fingerprint.py`;
  - the semantic view reads the agent's `DbtManifest` and slice 2's `metrics_catalog`;
  - the harness gained an arm 0, a backend's own error types, and the question passed to a
    backend that needs its kind.

**The fingerprint** (`sf check`, 2026-12-09 18:38 UTC; `agent/eval-out/slice5/`): 9 of 9 tables
OK at the snapshots Snowflake read. `fct_transactions` has 852,362 rows, checksum
1,831,320,209,754,526. A negative check (`dim_account` without its unknown member) differs, as
it must. Each Snowflake query took 0.7-2.0 s on `LHS_WH` (written as X-Small here; it is an
adaptive warehouse, billed per query, found 2026-12-16: [cost](cost.md#3c-what-does-the-gcp-path-cost-phase-5), "Correction").

**The PII proof** (`sf pii`, 2026-12-09 18:41 UTC, all OK):
- **Masked emails:** `dim_user` through Snowflake returned 2,201 emails, 0 unmasked (e.g.
  `j***@lirealty.com`).
- **Glue,** through the catalog integration as `lhs-snowflake`: `lhs_gold_pii`'s two tables
  and `lhs_truth.users` were refused, "Forbidden: User:
  arn:aws:sts::…:assumed-role/lhs-snowflake/snowflake is not authorized to perform:
  glue:GetTable on resource: …:database/lhs_gold_pii with an explicit deny in an identity-based
  policy". Silver's four PII tables and `lhs_silver.transactions` were refused "because no
  identity-based policy allows the glue:GetTable action".
- **S3:** Snowflake opened each metadata file directly through a scratch volume on the whole
  `warehouse/` prefix, dropped afterwards. `lhs_gold_pii`'s two tables and silver's four PII
  tables were refused: "Failed to read from Iceberg file 's3://…/warehouse/lhs_gold_pii/…':
  … not authorized to perform: s3:GetObject … with an explicit deny in an identity-based policy
  (Status Code: 403…". `lhs_gold.dim_user` read 2,203 rows by the same route, so the refusals
  are IAM's.
- **IAM's policy simulator** agreed on 22 cases. Explicit deny on silver's PII tables and files,
  `lhs_gold_pii` and truth. Implicit deny on other silver, `lhs_stream`, `lhs_gold_dev` and every
  write. Allowed on gold's tables and files.

**Findings:**

8. **The sign-up offered no region.** The account came up in us-east-2 (item 6), and the owner
   kept it.
9. **Case sensitivity is set on the database, not the integration.** `CATALOG_CASE_SENSITIVITY`
   is a clause of the catalog-linked `CREATE DATABASE` (default `CASE_INSENSITIVE`); in
   `REST_CONFIG` it is refused. With it, Snowflake SQL names Glue's lowercase tables unquoted.
10. **A linked table's snapshot comes from `SHOW ICEBERG TABLES`**
    (`auto_refresh_status.currentSnapshotId`), not `SYSTEM$GET_ICEBERG_TABLE_INFORMATION`, which
    is for tables Snowflake manages ("Failed to generate Iceberg metadata"). A table nobody has
    read reports no snapshot until it has been refreshed once, so `sf check` refreshes every
    table first and fails if a snapshot moves during the check.
11. **Grants raced the first sync.** `GRANT SELECT ON ALL ICEBERG TABLES` ran before the linked
    database had found its tables. `sf setup objects` is idempotent and was run again.
12. **Names in a semantic view are unique per table:** the `budget_amount` metric collided with
    the column of the same name, so a colliding metric takes a `_metric` suffix
    (`budget_amount_metric`).
13. **Cortex Analyst reported Claude Sonnet 4.6 on every answer,** our agent's model. The 7 to 9
    question gap is the systems', not the model's ([agent-eval.md](agent-eval.md)). Seven of
    Cortex's nine misses returned per-group rows where a total was asked; in five of them the
    rows add up to the key.

**What ends with the trial, and what a paid account would cost.** The trial ends 30 days after
2026-12-09 or at $400 of usage. The account is then suspended and its credit expires. The
slice used about $8 of it at list price, and the AWS side cost cents.
- `sf eval`, `sf check` and `sf pii` stop working then. `lhs-snowflake` stays until `destroy`
  (it costs nothing). The results stay in `agent-eval.md`, dated.
- A paid Enterprise account (list prices, 2026-12-07): $3.00 a credit, so Cortex Analyst at about
  $0.20 a question, plus warehouse time (X-Small at $3.00 an hour while it runs, or per query on
  an adaptive warehouse, which is what `LHS_WH` turned out to be, slice 4 of phase 5), plus the linked
  database's sync as Snowflake-managed compute. Idle, only the sync bills, and it stops when the
  database is dropped.
- Rebuilding on a new account takes: the sign-up and card (the owner), `sf setup trust`, a new
  `snowflake_trust` and an apply, then `sf setup objects` and `sf semantic`.
- **State after the run (2026-12-09):** `LHS` was dropped once the results were in, so the sync
  no longer uses credit. Gold in Glue and S3 is untouched. The warehouse, `LHS_ANALYST`,
  `LHS_CORTEX`, the integration, the volume and `LHS_SEMANTIC` remain, and none of them bills idle.
  `sf setup objects` then `sf semantic` restore `LHS` and the view for a rerun while the trial lasts.
- **Review fix (2026-12-09):** the committed semantic view had been generated from a stale
  `dbt/target`, so it differed from dbt's descriptions in punctuation only (CI's fresh parse
  caught it). It was regenerated. Cortex's run read the stale wording, which has the same meaning.
- **When the trial is over:** remove `snowflake_trust` from `terraform.tfvars` and apply (2 to
  destroy, with the owner's OK), or leave the role for the next `destroy`.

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
- Snowflake, for slice 5's verify items (read 2026-12-08): the sign-up page
  (signup.snowflake.com: "30-day trial with $400 in free credits", default Enterprise on AWS US
  East (Ohio)); docs.snowflake.com `user-guide/admin-trial-account`, `intro-regions`,
  `intro-editions`; Cortex Analyst's overview and REST API pages
  (`user-guide/snowflake-cortex/cortex-analyst`, `.../cortex-analyst/rest-api`), semantic views
  (`user-guide/views-semantic/overview`, `semantic-view-yaml-spec`), `cross-region-inference`
  and `model-availability`; Iceberg: `tables-iceberg` (limitations),
  `tables-iceberg-configure-catalog-integration-glue` and `-rest-glue`,
  `tables-iceberg-configure-external-volume-s3`, `tables-iceberg-catalog-linked-database`,
  `tables-iceberg-auto-refresh`, `tables-iceberg-data-types`;
  `developer-guide/snowflake-rest-api/authentication`; the Snowflake Service Consumption Table
  (PDF, effective 2026-12-07: Table 2(a) on-demand credit prices, Table 6(d) Cortex Analyst).
