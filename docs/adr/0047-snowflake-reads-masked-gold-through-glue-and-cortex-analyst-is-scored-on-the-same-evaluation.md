# ADR 0047: Snowflake reads masked gold through Glue, and Cortex Analyst is scored on the same evaluation

- Status: Accepted, 2026-12-09. The owner decided phase 4 D8 on 2026-12-08: Snowflake and Cortex
  Analyst as an optional slice 5, on a trial, not in place of the Bedrock agent. On 2026-12-09
  the owner kept the trial account in AWS us-east-2, chose key-pair authentication, added the
  credit card that turns on Cortex, approved the apply and set a $12 cap. Slice 5 built and ran
  it.
- Date: 2026-12-09

## Context

ADR 0046's evaluation doesn't care who answers: truth, the key and the rules are
vendor-neutral. Snowflake reads Iceberg tables from the Glue catalog. Cortex Analyst, its
text-to-SQL service, answers questions from a semantic model. So the same 40 questions can go to
a second agent, built by a vendor on the same gold and the same metadata.

The constraints are the repo's: no IAM user or access key (ADR 0009), engines outside AWS see
masked PII only (ADR 0038), anything not in AWS is rebuilt from files in the repo (ADR 0012),
and metrics are defined once (ADR 0043).

D8's verify items, from Snowflake's docs on 2026-12-08 ([phase 4](../phase4-design.md), "As
built: slice 5"):

- a trial gives 30 days and $400;
- AI features need a credit card on the trial account;
- Cortex Analyst picks its model itself, Claude Sonnet 4.6 first;
- Snowflake reads Glue's Iceberg tables through a catalog integration, and writes to them unless
  told not to;
- Snowflake assumes a customer's role from its own AWS principal with an external ID.

## Decision

1. **`lhs-snowflake`, in `terraform/lakehouse`**, is trusted by Snowflake's IAM user for this
   account, with one external ID of ours (`lhs_snowflake_<account locator>`). The catalog
   integration and the external volume both carry that ID. Snowflake would otherwise generate a
   new one for the integration on every recreate. The trust values are a variable in the
   owner's `terraform.tfvars`, printed by `sf setup trust`; the role exists only once they are
   set. No key exists on our side.
2. **It reads `lhs_gold` only,** Glue and S3, with ADR 0038's denies on silver's PII tables and
   `lhs_gold_pii`, and the agent's denies on truth and the reconcile copies. It has no write
   permission. Snowflake's own read-only switches are set as well: `ALLOW_WRITES = FALSE` on the
   volume, `ALLOWED_WRITE_OPERATIONS = NONE` on the database.
3. **The Glue Iceberg REST catalog** (`CATALOG_SOURCE = ICEBERG_REST`, SigV4), as every engine
   reads it (ADR 0026), and a **catalog-linked database** limited to `lhs_gold`. It follows
   dbt's daily rebuilds without a per-table `CREATE ICEBERG TABLE`.
4. **Snowflake's objects are SQL in `snowflake/sql/`,** applied by `sf setup` with the owner's
   key pair (kept in `~/.snowflake/`, never in git). Cortex runs as a service user,
   `LHS_CORTEX`, whose default role `LHS_ANALYST` can read gold and the semantic view, use the
   warehouse and use Cortex Analyst, and nothing else.
5. **The semantic view is generated from dbt** (`sf semantic`): tables, columns, descriptions
   and keys come from the manifest through the agent's `DbtManifest`, and the ten metrics come
   from slice 2's `metrics_catalog`. So Cortex gets what the agent's arm 3 gets, never
   hand-copied. CI regenerates it and fails when it is stale.
6. **Cortex Analyst is a backend of the same harness** (`sf eval`): same key, same ledger
   pattern (its own file and cap), same fingerprint check on gold. Cortex gets each question's
   text only. The harness runs the SQL Cortex returns, as `LHS_CORTEX`, and reads the answer from
   the result by fixed rules per answer kind, then scores it with ADR 0046's rules. The two
   behaviour questions go to the same grader.
7. **Snowflake joins the cross-engine fingerprint** (`sf check`, its forms beside Athena's and
   DuckDB's in `lhs_md/fingerprint.py`) before Cortex is scored on gold.

## Alternatives considered

- **Cortex in place of the Bedrock agent (D8 C):** saves about $2 a run and costs the ability
  to rerun after the trial.
- **`CATALOG_SOURCE = GLUE`** (the Glue API rather than its REST endpoint): it works the same
  way, but it is a second access path, where every other engine uses REST.
- **Vended credentials through Lake Formation:** no external volume needed, but gold is under
  IAM, not Lake Formation (ADR 0039 keeps Lake Formation to `lhs_gold_pii`).
- **A YAML semantic model on a stage:** still supported, but Snowflake now recommends semantic
  views. A view is a database object that grants control.
- **Cortex Agents** in place of the Analyst API: Snowflake's recommended successor, billed by
  token, with orchestration and tools of its own. The Analyst API is the like-for-like contestant
  (a question in, SQL out) and has a per-message price.
- **A Snowflake account in us-west-2:** saves cents of cross-region transfer. The trial's
  sign-up placed the account in us-east-2, and moving it would mean a new account.

## Consequences

- The fingerprint shows Snowflake equal to Athena on all nine gold tables. The PII proof shows
  Snowflake reading masked emails, and refused by IAM on `lhs_gold_pii`, silver and truth, at
  Glue and at S3, with the errors recorded ([phase 4](../phase4-design.md), "As built: slice
  5").
- The comparison is published in [agent-eval.md](../agent-eval.md): Cortex Analyst 31/40 by
  the harness (30 to 32 on a person's reading), against the Bedrock agent's 39/40 on the same
  key, at $0.20 against $0.04 a question. Cortex reported Claude Sonnet 4.6, the Bedrock agent's
  model, so the comparison is two systems on one model. Most of Cortex's misses returned
  per-group rows where a total was asked.
- **What ends with the trial:** the account is suspended after 30 days or $400, whichever comes
  first. `sf eval` can't run again without a new account (rebuilt from `snowflake/` and one
  apply) or a paid one. The results page stays, dated. The Bedrock agent stays the reproducible
  baseline.
- **What a paid account would cost** (list prices, 2026-12-07): Enterprise credits at $3.00
  on demand. Cortex Analyst at 67 credits per 1,000 messages, about $0.20 a question. An X-Small
  warehouse at 1 credit an hour while it runs, suspended after a minute idle (amended
  2026-12-16: Snowflake created `LHS_WH` as an adaptive warehouse, billed per query;
  `docs/cost.md` 3c, "Correction"). The linked
  database's sync bills as Snowflake-managed compute. Storage is S3's, ours. Idle, the account
  costs only the sync. `ALTER DATABASE LHS SET ... SYNC_INTERVAL_SECONDS` or dropping `LHS`
  stops even that.
- Snowflake's IAM user is in Snowflake's AWS account. `lhs-snowflake`'s trust names it, and
  `destroy` removes the role. Revocation is the role's "revoke active sessions" or `destroy`.
