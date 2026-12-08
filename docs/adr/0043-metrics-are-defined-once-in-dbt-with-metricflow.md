# ADR 0043: Metrics are defined once, in dbt, with MetricFlow

- Status: Accepted, 2026-12-08: the owner decided phase 4 D2 ("B if MetricFlow compiles for
  Athena, else C"), and slice 2's verify items selected B
- Date: 2026-12-08

## Context

"Spend" meant non-canceled purchases less refunds in `mart_account_monthly_spend`, and
something close to that in `motherduck/queries/` and the reconcile tests. No metric was defined
in one place. Phase 4's agent (D4) needs a `list_metrics` tool, and its evaluation (D6) measures
what the definitions are worth. D2 chose MetricFlow (B) if open-source MetricFlow compiles SQL
that Athena runs, and metric definitions in dbt `meta` (C) if not. It also asked under which
licence MetricFlow ships today.

Slice 2 checked both against the packages themselves on 2026-12-08:

- **Licence:** `metricflow` 0.214.0 and `dbt-metricflow` 0.16.0 (PyPI, both released
  2026-11-16) declare `License-Expression: Apache-2.0`, and the wheels ship the Apache 2.0
  licence text. `dbt-semantic-interfaces` 0.10.5 is Apache-2.0 too.
- **Athena:** MetricFlow has an Athena renderer of its own
  (`metricflow/sql/render/athena.py`, `AthenaSqlPlanRenderer`, a subclass of the Trino
  renderer), and `dbt-metricflow` maps the dbt adapter type `athena` to it. With dbt-athena
  1.11.1, `mf query` compiled and ran ratio and joined metrics on Athena engine v3 (prod gold,
  read-only, under `lhs-dbt`).
- **The one catch:** `dbt-metricflow`'s `[dbt-athena]` extra pins `dbt-athena-community<1.10`.
  We install `dbt-metricflow` without the extra. It needs only `dbt-core>=1.11,<1.13`, and our
  adapter serves it. `uv add` added packages only: no version in `uv.lock` changed.

## Decision

1. **Metrics are MetricFlow semantic models and metrics in `dbt/models/semantic/_metrics.yml`:**
   four semantic models over gold (`fct_transactions`, `dim_account`, `dim_card`,
   `mart_budget_period_spend`) and ten metrics. Seven are the ones D2 named: spend, refunds,
   refund rate, transaction count, average ticket, budget utilization and active cards. Three
   more exist because a MetricFlow ratio's numerator and denominator must be metrics: purchases
   (for refund rate and average ticket), plus budget spend and budget amount (for budget
   utilization). Each is also a fair question on its own.
2. **Money means what the marts mean:** approved is "not canceled" (pending and cleared alike),
   and refunds are negative amounts. Spend is approved purchases less approved refunds, which is
   `approved_spend - refunded_amount` in `mart_account_monthly_spend`.
3. **Every metric is checked against an independent query** (`dbt/metric_checks/<metric>.sql`,
   run by `scripts/check_metrics.py`). The query comes from the marts, silver or
   `fct_transactions` through other paths, and never from the semantic layer. Results must
   match row for row: money to the cent, counts exactly, ratios to a relative 1e-9.
4. **The agent reads the metrics from dbt's semantic manifest** through
   `scripts/metrics_catalog.py`: name, description, gold model, measures with their SQL, the
   ratio formula, and the dimensions as `mf query --group-by` names them. A pytest runs
   `dbt parse`, which runs MetricFlow's semantic validation with no AWS, and lists them.
5. **MetricFlow's required time spine is a view in `lhs_staging`** (`metricflow_time_spine`),
   not an Iceberg table in a published layer: only MetricFlow on Athena reads it.
6. **No PII dimension:** `dim_user` is in no semantic model, so no metric groups by a person,
   even a masked one (ADR 0038).

## Alternatives considered

- **C, definitions in `meta`:** no engine, so the agent writes every metric's SQL itself, and
  nothing checks that two uses of "spend" agree. It was the fallback only if Athena wasn't
  supported.
- **The dbt Semantic Layer (dbt Cloud):** a hosted API over the same YAML. It needs a dbt Cloud
  account, and this repo runs dbt Core. It is the production answer for serving metrics to BI
  tools.
- **Metrics as SQL views or marts:** one table per question shape; the grid of metrics by
  dimensions doesn't fit in tables.

## Consequences

- One definition serves `mf query`, the agent's tool (slice 3), the third ablation arm (D6), and
  slice 5's Cortex Analyst semantic model, which is generated from the same YAML.
- `dbt parse` now fails on an invalid metric. CI's pytest runs it, so a broken metric fails CI
  without AWS.
- `mf` always reads `target/semantic_manifest.json` and the profile's default target (`dev`).
  The checks run on `dev`; a check on prod would need a profile switch.
- A metric's meaning is a contract, like a column's (ADR 0040): changing what `spend` counts is
  a breaking change for the agent and its evaluation, and needs its own ADR.
