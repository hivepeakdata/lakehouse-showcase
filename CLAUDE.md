# Lakehouse Showcase

Portfolio project: a lakehouse on AWS for a simulated expense-management product.
Simulator → S3 landing (parquet) → PySpark bronze (Iceberg) → dbt silver/gold (Iceberg) → queried
from MotherDuck and DuckDB (Snowflake and Databricks later). Orchestrated by Airflow,
provisioned by Terraform.

The owner must be able to explain every design choice in interviews. When you make a non-obvious
choice, say why in the PR/commit description, and propose an ADR in `docs/adr/` for significant ones.

## Layout

```
simulator/        Python data simulator (uv project), complete
  config/platforms.yml   the spec: tables, columns, volumes, distributions (source of truth)
  src/expense_sim/       package; stream.py is `sim stream`, the Kafka replay (ADR 0030),
                         and `--sink pubsub` for phase 5 (the `gcp` extra);
                         avro.py the Avro contract and registry wire format (ADR 0041)
  tests/                 spec tests + invariant tests
  kafka/                 local single-broker Kafka (docker compose) and check_order.py for an
                         end-to-end `sim stream` run; not part of pytest
terraform/        AWS infrastructure (S3 landing and bronze complete; silver/gold add to lakehouse/)
  bootstrap/             management account: the Terraform state bucket. Never destroyed.
  org/                   management account: member account, Identity Center, SCPs, CloudTrail,
                         budget. Never destroyed.
  lakehouse/             member account: buckets, workload roles, Glue databases, bronze jobs,
                         Athena workgroups, truth tables, S3 access logs (ADR 0028).
                         Destroyed after demos.
  gcp/                   phase 5: the GCP project's Pub/Sub topic on the generated contract,
                         BigQuery subscription and dataset, Cloud Storage subscription (Avro
                         files) with the GCS notification Snowpipe pulls, Snowflake's two
                         service accounts' grants, dead-letter topic, lhs-check, the org
                         policies (no keys; allowed members), budget; freshness.tf (slice 4's
                         function) and beam.tf (slice 5's Dataflow window, `beam_window`).
                         State in the AWS state bucket. Disposable.
scripts/          sim_run.sh: run the simulator and upload to S3 (ADR 0011), registering truth's
                  partitions in Glue with truth_partitions.py (ADR 0025); dbt_run.sh (D9);
                  image_push.sh: build and push the ECS task image (ADR 0022);
                  stream_produce.sh: create the topic, replay landing days to Kafka (ADR 0030);
                  contract_diff.py: the CI gate on contract versions (ADR 0036; tested in dbt/)
                  cost_report.sh: what the showcase cost, from Cost Explorer, read-only (D7)
                  beam_window.sh: start, watch and drain phase 5's Dataflow job (ADR 0053)
contracts/gold/   generated ODCS v3 files, one per gold table (dbt/scripts/gen_contracts.py)
contracts/kafka/  generated Avro schema of lhs.transactions.v2 (`sim avro-schema`, ADR 0041)
Dockerfile        the pipeline task image (sim_run.sh and dbt_run.sh on ECS Fargate)
docs/
  simulator-design.md    design and build slices for the simulator
  s3-landing-design.md   design and build slices for S3 landing and Terraform (complete)
  bronze-design.md       design and build slices for PySpark bronze on Iceberg (complete)
  silver-gold-design.md  design and build slices for dbt silver and gold on Athena (complete)
  airflow-design.md      design and build slices for orchestration on MWAA Serverless (complete)
  showcase-week.md       the unattended week's hiccup log (Airflow slice 5)
  motherduck-design.md   design and build slices for querying silver and gold from MotherDuck
                         and DuckDB (complete; ADRs 0026-0027)
  streaming-design.md    phase 2: Kafka (MSK Serverless) and Spark Structured Streaming in
                         demo windows (complete; ADRs 0029-0034)
  phase3-design.md       phase 3: CI, data contracts, PII governance, cost write-up
                         (decided 2026-12-07, ADRs 0035-0041; slices 1, CI, 2,
                         contracts, and 3, PII governance, built 2026-12-07; slices 4,
                         the Kafka contract, and 5, the cost write-up, 2026-12-08: complete)
  phase4-design.md       phase 4 (decided 2026-12-08, ADRs 0042-0047): gold
                         descriptions and metrics, an agent on Bedrock with read-only tools
                         on masked gold, evaluated against truth; optional slice 5,
                         Snowflake and Cortex Analyst on the same evaluation (slices 1-3
                         built 2026-12-08; slice 4, the evaluation, built and run 2026-12-09;
                         slice 5, Snowflake and Cortex on a trial, built and run 2026-12-09)
  phase5-design.md       phase 5 (decided 2026-12-16, ADRs 0048-0053): GCP ingestion, Pub/Sub
                         fanning out to BigQuery and to Snowflake through Snowpipe, no keys,
                         landing == BigQuery == Snowflake; optional slice 5, a Beam pipeline
                         run once on Dataflow (slices 1-3 built 2026-12-16; slice 4, the
                         keyless freshness function, 2026-12-17; slice 5, Beam on Dataflow,
                         built 2026-12-17 and run 2026-12-18: complete)
  agent-eval.md          phase 4 slice 4's results: accuracy per arm and band, every failure
                         with its reason, cost per question (ADR 0046); slice 5's comparison
                         with Cortex Analyst (ADR 0047)
  cost.md                what the showcase cost (Cost Explorer, usage APIs, access logs) and
                         what it would cost at other scales or in production (estimates)
  runbooks/              manual steps Terraform can't do (AWS account set-up; starting,
                         watching and stopping the showcase; opening and closing a streaming
                         window)
  adr/                   architecture decision records
spark/            PySpark bronze job and the streaming job (uv project)
  src/lhs_bronze/        package: day and backfill jobs, `bronze check`
  src/lhs_stream/        package: the streaming job (foreachBatch to transaction_events and
                         spend_by_minute) and `stream check` (ADRs 0031, 0033, 0034);
                         values.py decodes JSON (v1) or registry-framed Avro (v2, ADR 0041)
  glue/bronze_entry.py   Glue entry point, the only Glue-aware file (ADR 0013)
  glue/stream_entry.py   the streaming job's Glue entry point, the only file with Kafka options
                         (and the one that reads writer schemas from the registry)
  tests/                 local Spark and Iceberg, no network
dbt/              dbt project on Athena (uv): staging views, silver, truth tests, gold
  data_tests/            dbt generic tests;  tests/ is pytest (no AWS)
  models/truth/           truth sources, per-reconcile truth copies (ADR 0024) + reconciliation
                          tests on them, enabled only under reconcile targets
  models/gold/            dims, fct_transactions, marts; business tests in data_tests/gold/;
                          PII masked by macros/pii.sql (ADR 0038)
  models/gold_pii/        generated raw-PII lookups in lhs_gold_pii, LF-tagged by dbt (ADR 0039)
  scripts/gen_silver_yml.py   generates silver/_silver.yml and truth/_truth.yml from platforms.yml
  scripts/gen_contracts.py    generates contracts/gold/ from gold/_gold.yml (enforced contracts)
  scripts/gen_gold_pii.py     generates models/gold_pii/ from the spec's pii classes
  scripts/gen_gold_docs.py    generates models/gold/_spec_docs.md (gold's descriptions) from the
                              spec's `description` keys (ADR 0042)
motherduck/       MotherDuck and DuckDB over silver, gold and lhs_stream (uv):
                  `md secret | check | queries | pii`, the cross-engine fingerprint and the PII
                  proof; queries/ holds the showcase SQL (ADRs 0026-0027, 0038)
airflow/          workflows for MWAA Serverless (uv project, Python 3.12; ADRs 0021-0023)
  workflows/             lhs_daily, lhs_backfill, lhs_stream_window: dag-factory YAML as
                         Terraform templates
  src/lhs_airflow/       code package: resolve_day, mark_done, maintenance gates, the stream
                         window's day range and streamed/ markers (boto3 only)
  tests/                 pytest, no network: task rules, templates vs Terraform, D5's table
  local/                 run.sh: the same YAML in local Docker Airflow (UI, screenshots)
  gate/                  slice 1's gate templates, kept for the record (not deployed)
agent/            phase 4's agent (uv): an MCP server of four read-only tools on masked lhs_gold,
                  run locally as lhs-agent; the same tools serve the SDK's tool runner on
                  Bedrock (ADRs 0044-0045)
  src/lhs_agent/         tools.py (list_tables, describe_table, list_metrics, run_query),
                         sql_guard.py (one SELECT, row limit), catalog.py (Glue + dbt manifest),
                         athena.py, server.py (MCP), model.py (Bedrock client, tool runner),
                         prompt.py, proof.py (`agent proof`, D5)
  src/lhs_agent/eval/    slice 4's evaluation (ADR 0046): templates.py (questions, truth and
                         gold SQL), key.py (the key, as lhs-reconcile only), score.py, grade.py
                         (Claude grades the two behaviour questions), harness.py (arms, cap,
                         ledger), report.py
  eval-out/              the key, run records and spend ledger: local only, gitignored
  tests/                 fake Glue, fake Athena, no model, no network
snowflake/        phase 4 slice 5 (uv): Snowflake reads masked lhs_gold through the Glue Iceberg
                  REST catalog as lhs-snowflake; Cortex Analyst answers the evaluation (ADR 0047)
  sql/                   10_trust.sql (volume, catalog integration), 20_objects.sql (linked db,
                         warehouse, LHS_ANALYST role, LHS_CORTEX service user), applied by `sf setup`;
                         30_gcp.sql (phase 5: GCS integrations, LHS_GCP.RAW.TRANSACTIONS, the
                         auto-ingest pipe, LHS_GCP_CHECK), by `sf setup gcp-trust` then `gcp`;
                         40_freshness.sql (slice 4: LHS_FRESHNESS, a workload-identity service
                         user, read-only), by `sf setup freshness --subject <unique id>`
  semantic/lhs_gold.yaml the semantic view, generated from dbt by `sf semantic` (CI checks it)
  src/lhs_sf/            setup, semantic, check (fingerprint), pii (proof), cortex (the harness's
                         Cortex backend), cli (`sf`)
gcp/              phase 5 (uv): `gcp check` (landing == BigQuery == Snowflake, row for row,
                  duplicates reported, the pipe's refused files fail their days; ADR 0052),
                  `gcp refuse` (bad messages refused at publish), `gcp dead-letter` and
                  `gcp pipe-refusal` (messages the schema accepts and a warehouse can't store);
                  `gcp beam-check` (slice 5's Dataflow output == landing == spend_by_minute);
                  with gcp/beam, the only packages importing Google's clients besides the
                  simulator's sink
  freshness/             slice 4's Cloud Run function (ADR 0055): freshness.py (the rules, no
                         clients), main.py (BigQuery, Snowflake and S3 reached keylessly)
  beam/                  slice 5's Beam pipeline (ADR 0053), its own uv project: Beam 2.78 on
                         Python 3.12 pins pyarrow < 26 and protobuf < 7; spend.py mirrors
                         lhs_stream's spend_by_minute, pipeline.py is its only I/O
.mcp.json         Claude Code's config for the agent's MCP server (`agent serve`)
```

The simulator, S3 landing, bronze, silver and gold (dbt), Airflow and MotherDuck are complete:
phase 1 is done (Airflow's slice 5, the unattended week, ran 2026-11-17 to 11-24:
`docs/showcase-week.md`; MotherDuck's slices 1-3 passed 2026-12-02). Phase 2, streaming, is
complete too: its slices 1-4 passed 2026-12-03 to 12-05 (`docs/streaming-design.md`).
Phase 3 is complete: slices 1-5 built 2026-12-07 to 12-08 (CI, contracts, PII governance, the
Kafka contract, which moved the stream to Avro on `lhs.transactions.v2`, ADR 0041, and the cost
write-up, `docs/cost.md`).
Phase 5's required slices are complete: 1-3 built 2026-12-16 (Pub/Sub on the generated contract
into BigQuery and, through Snowpipe, Snowflake; `gcp check`; alerts; cost in `docs/cost.md` 3c;
ADRs 0048-0052, 0054). Optional slice 4, the cross-cloud freshness function, was built
2026-12-17 (ADR 0055), and optional slice 5, Beam on Dataflow, was run once 2026-12-18 and
matched `spend_by_minute` (ADR 0053): phase 5 is complete.
Change any of them only to fix a bug or when a later phase needs something, and then follow the
matching "Working on ..." section below.

## Working on the simulator

- Read `docs/simulator-design.md` first. Implement one build slice at a time; don't start the next
  slice until the current slice's "done when" criteria pass.
- `platforms.yml` is the contract. If code needs a column, distribution or rule that isn't in the
  spec, update the spec (and keep `uv run sim validate` passing) instead of hardcoding it.
- Every rule under `rules:` / `lifecycle:` needs an invariant test in `tests/` that runs against
  generated truth data at small scale (`scale=0.01`).
- Determinism: all randomness flows from the run seed through `numpy.random.SeedSequence`. Never use
  the `random` module, `uuid.uuid4()` or wall-clock time inside generators. Generate UUIDs from the
  seeded generator (e.g. `uuid.UUID(bytes=rng.bytes(16), version=4)`).
- Vectorize with numpy/polars. Faker only builds name pools up front; no per-row Faker calls.
- Use polars (not pandas) for DataFrames and pyarrow/polars for parquet.
- Money is `Decimal`-safe: store cents as int64 internally, emit `decimal(18,2)`.
- All timestamps are UTC.

## Working on bronze (spark/)

- Read `docs/bronze-design.md` and ADRs 0013-0014 first. One build slice at a time; decisions
  recorded there are settled; if one looks wrong, say so instead of working around it.
- The job code is plain PySpark: no `awsglue` APIs (`GlueContext`, DynamicFrames, bookmarks).
  It takes a `SparkSession` and a date; only the entry-point script knows about Glue (ADR 0013).
- Local versions match Glue 6.0: `pyspark` 4.1 on Python 3.13, Iceberg 1.11 Spark runtime.
- Bronze never cleans, deduplicates or renames: landing columns and types unchanged, plus the
  lineage columns (ADR 0014). Expected schemas come from `simulator/config/platforms.yml`; never
  hardcode a column list.
- Reruns replace a day with `overwrite(col("_landing_date") == D)` for every table, even one with
  no landing folder for D; never `append` or `overwritePartitions()` (ADR 0014). Every
  overwrite goes through `_commit_guard`, so overlapping runs fail instead of overwriting.
- Maintenance (`maintenance.py`) must never change a table's data. Every table: the row count
  from metadata is unchanged, and orphan removal deleted no referenced file. A table compaction
  rewrote (every table with `--verify full`): the data-column checksum is unchanged. Any
  difference fails the run.
- Tests: pytest, local Iceberg catalog in a temp directory, scale 0.01 landing, no network (the
  Iceberg jar is cached by a setup step, never downloaded during tests).
- Infrastructure for bronze lives in `terraform/lakehouse` and follows the Terraform rules below.

## Working on silver and gold (dbt/)

- Read `docs/silver-gold-design.md` and ADRs 0015-0020 first. One build slice at a time;
  decisions recorded there are settled; if one looks wrong, say so instead of working around it.
- dbt-athena on Athena engine v3; every silver and gold table is Iceberg (format version 2) in
  the Glue catalog, created by dbt, never by Terraform. Staging models are views in
  `lhs_staging`; silver and gold are tables, never views (other engines can't read Athena views).
- Silver is `<table>_versions` plus `<table>` (current), merged on the version key from the
  `_landing_date` watermark; a change to a model's logic means `--full-refresh` (ADR 0016).
- `platforms.yml` is the source of accepted values and residual thresholds; generate, never
  hand-copy (D5).
- Never give `lhs-dbt` (or any pipeline model) truth access: truth is read only by `tag:truth`
  nodes under the `reconcile` targets and `lhs-reconcile` (ADR 0017). Each reconcile copies each
  truth table once (`truth_<t>` models in `lhs_reconcile`, data in its own Athena results) and the
  tests read the copies (ADR 0024).
- Maintenance (`OPTIMIZE`, `VACUUM`) must never change a table's data: row counts and
  data-column checksums unchanged, or the run fails (ADR 0018).
- Develop against the `dev` target (`_dev` databases); dbt needs AWS, pytest still doesn't.

## Working on Airflow (airflow/)

- Read `docs/airflow-design.md` and ADRs 0021-0023 first. One build slice at a time; decisions
  recorded there are settled; if one looks wrong, say so instead of working around it.
- Airflow only orchestrates: ECS tasks (`EcsRunTaskOperator`) and Glue jobs do the work, each
  under its own role; `lhs-airflow` has no data access (ADR 0022). The code package uses only
  what MWAA Serverless pre-installs (boto3, Airflow); its tasks reach S3 and CloudWatch Logs only.
- The day comes from `done/<D>` markers in `s3://lhs-<acct>-ops/airflow/`, written after
  `reconcile` passed (ADR 0023); never use `{{ ds }}`, catch-up or `depends_on_past`.
- Workflows deploy through Terraform (`terraform/lakehouse/workflows.tf`); a template variable
  must exist in `local.workflow_vars` (the tests check). Serverless limits: retries <= 3,
  `retry_delay` <= 300 s, `execution_timeout` <= 3600 s, cron not `rate()`.
- `lhs_daily` is scheduled only through `daily_schedule` in the owner's `terraform.tfvars`.
- Code must be committed before `scripts/image_push.sh` (it builds from `git archive`).

## Working on streaming (phase 2)

- Read `docs/streaming-design.md` and ADRs 0029-0034 first. One build slice at a time; decisions
  recorded there are settled; if one looks wrong, say so instead of working around it.
- Streaming runs only in windows: everything that bills by the hour (MSK Serverless, the Glue
  VPC connection, interface endpoints) sits behind `streaming_enabled` in `terraform/lakehouse`,
  default `false`. Opening and closing a window are applies, each with the owner's OK; remind
  the owner to close a window when the work in it is done (ADR 0029).
- Messages are landing rows of `transactions`, keyed by transaction id, replayed by
  `sim stream`; the consumer's schema comes from `platforms.yml`, never hand-copied (ADR 0030).
  Since phase 3 slice 4 they are Avro on `lhs.transactions.v2` under the Glue Schema Registry
  (ADR 0041); v1 (JSON: ISO UTC timestamps with microseconds and `Z`, decimals as strings)
  stays as phase 2 left it.
- The topic is created by `sim stream --create-only` (`stream_produce.sh create-topic`) with
  `retention.ms=-1`, before the Glue job starts: messages carry event time, so the default
  7-day retention would delete a replayed day within minutes (slice 2).
- `lhs_stream` (in `spark/`) is plain PySpark with Spark's own Kafka source; only
  `spark/glue/stream_entry.py` knows about Glue and Kafka options. `transaction_events` is raw
  like bronze: no dedup, no renames (ADRs 0014, 0031).
- Kafka authentication is IAM only; no SASL/SCRAM secrets, no keys (ADR 0009).
- `stream check` must pass for every replayed day: the stream equals bronze row for row (ADR 0033).
- Tests: no Kafka, no network (`MemoryStream` or a file source, local Iceberg; a fake sink for
  the producer).

## Working on phase 3 (CI, contracts, PII governance, cost)

- Read `docs/phase3-design.md` and ADRs 0035-0040 first. One build slice at a time; decisions
  recorded there are settled; if one looks wrong, say so instead of working around it. Items
  marked "verify" are checked in their slice before anything rests on them.
- CI (GitHub Actions) never gets cloud credentials: no OIDC role, no `plan`, no Athena. Actions
  are pinned by commit SHA (ADR 0035).
- `platforms.yml` stays the one source: contract versions and `pii` classes live there, and
  ODCS files, dbt `meta` and LF-Tags are generated from it. A major change needs a major
  version bump and an ADR in the same commit (ADR 0036).
- Gold models have enforced contracts and a `contract_version` (ADR 0037).
- PII: masked in `lhs_gold`, raw only in `lhs_gold_pii`; `lhs-motherduck` never reads raw PII
  (ADR 0038). Lake Formation only in hybrid mode on `lhs_gold_pii`; never revoke
  `IAM_ALLOWED_PRINCIPALS` elsewhere (ADR 0039). The data lake administrator is a runbook
  step: never manage `aws_lakeformation_data_lake_settings` in Terraform (its delete empties
  the IAM-only defaults; ADR 0039's amendment).
- A change in what a column's values mean is a major version, even with the same name and
  type (ADR 0040).
- Kafka contract (slice 4, ADR 0041): `contracts/kafka/*.avsc` is generated from
  `platforms.yml` (`sim avro-schema`; CI checks it); Terraform registers versions (BACKWARD);
  producers never auto-register. The provider reports success when the registry refuses a
  version (status FAILURE): a schema change is done only when the next plan is empty and
  `sim stream --create-only` resolves the version.

## Working on the agent (phase 4, agent/)

- Read `docs/phase4-design.md` (D3-D7) and ADRs 0044-0045 first. Decisions recorded there are
  settled; if one looks wrong, say so instead of working around it.
- Claude is reached only through Bedrock under the `lhs-agent` role, on a US inference
  profile: `us.anthropic.claude-sonnet-4-6` (the model, `config.MODEL`) or
  `us.anthropic.claude-opus-5-5` (kept for when AWS grants it quota). Never an Anthropic API
  key, IAM user or access key (ADRs 0009, 0044). The org SCP exempts exactly those profiles:
  adding a model is an apply in `terraform/org` too, with the owner's OK.
- Never give `lhs-agent` truth, silver, `lhs_stream` or `lhs_gold_pii` access, or any write.
  `run_query`'s SQL check is defence in depth; IAM is the guarantee, and `agent proof` must
  pass after any change to the role, the workgroup or the tools (ADR 0045).
- Tool functions stay plain Python in `tools.py`, shared by the MCP server and the tool
  runner; the evaluation must use the same functions. `list_metrics` imports
  `dbt/scripts/metrics_catalog.py`; never copy it.
- Model calls cost money: keep runs small, and report tokens and cost (`agent ask` prints
  both). Tests never call a model or AWS.

## Working on the evaluation (phase 4 slice 4, agent/src/lhs_agent/eval/)

- Read `docs/phase4-design.md` (D6, D7, "As built: slice 4") and ADR 0046 first.
- The key is computed only as `lhs-reconcile` (`agent eval key` refuses any other role) and
  stays in `agent/eval-out/`, gitignored; `lhs-agent` never gets truth or key access, and the
  model gets each question's text and nothing else.
- A question is kept only when its truth SQL and gold SQL give the same single answer, and no
  template may read a residual column (`spec.residual_columns`, from `gen_silver_yml.py`):
  never hand-copy the residual list.
- Every model call, the grader's included, goes through the harness's ledger and the owner's
  cap; ask the owner before raising it. The harness refuses to run if gold changed since the
  key (a daily run): recompute the key first.

## Working on Snowflake (phase 4 slice 5, snowflake/)

- Read `docs/phase4-design.md` (D8, "As built: slice 5") and ADR 0047 first.
- Snowflake-side objects are created only from `snowflake/sql/` and the generated semantic view,
  by `sf setup` and `sf semantic`; never by hand in Snowsight, so a new account rebuilds.
- `lhs-snowflake` reads `lhs_gold` only, never raw PII, silver or truth; its trust (Snowflake's
  IAM user, our external ID) is `snowflake_trust` in the owner's `terraform.tfvars`. `sf pii`
  must pass after any change to the role, the volume or the integration.
- Snowflake credentials are key pairs in `~/.snowflake/` (connections `lhs`, `lhs_cortex`),
  never in the repo. The account, its terms and its credit card are the owner's.
- The semantic view is generated from dbt's parse output (`DbtManifest`, `metrics_catalog`):
  never hand-edit `semantic/lhs_gold.yaml`; regenerate after a gold or metric change.
- Cortex messages and warehouse time cost credits: `sf eval` goes through its own ledger
  (`agent/eval-out/spend-slice5.json`) and the owner's cap. The trial ends 30 days after
  sign-up (2026-12-09) or at $400; remind the owner what stops then.

## Working on phase 5 (GCP ingestion: gcp/, terraform/gcp, snowflake/sql/30_gcp.sql)

- Read `docs/phase5-design.md` (D1-D9 and the "As built" sections) and ADRs 0048-0055
  first. One build slice at a time; decisions recorded there are settled; if one looks wrong,
  say so instead of working around it.
- No service account keys, ever (ADR 0049): the project's org policy refuses them. People use
  `gcloud auth login` and application-default credentials; workloads are keyless service
  accounts; `gcp check` reads BigQuery as `lhs-check` by impersonation; Snowflake reaches GCP as
  its own two service accounts, granted in `terraform/gcp/snowflake.tf`. A grant to anyone
  outside the organization goes through `iam.managed.allowedPolicyMembers` by name; never turn
  the constraint off.
- The Pub/Sub schema is `contracts/kafka/lhs.transactions.v2.avsc` itself, read with `file()`
  (ADR 0051); BigQuery's columns are derived from it in HCL and Snowflake's by `sf setup`. Never
  hand-copy a column list; a contract change follows ADR 0036 (CI and the major-version rule).
- Raw tables keep duplicates (`lhs_gcp.transactions_raw`, `LHS_GCP.RAW.TRANSACTIONS`); dedup is
  a query on `replay_id` with `_event_seq` (or `message_id`), never a change to raw (D5).
- `gcp check` must pass on both sides for every replayed day (ADR 0052). A day is replayed once:
  a second replay of it is a failure, so use a new day. Probes use days no replay publishes
  (2000-01-01 to 2000-01-03) and carry a `probe` attribute.
- Snowflake objects only from `snowflake/sql/30_gcp.sql` by `sf setup gcp-trust` and `sf setup
  gcp`; never by hand. Never `CREATE OR REPLACE` the pipe: it drops the load history and
  reloads every file in the bucket (ADR 0050). Recover a refused file with `sf gcp-reload`
  (runbook), never by re-replaying the day.
- Alerts (ADR 0054): "stalled" (oldest unacked message over 10 minutes on the two delivery
  subscriptions or Snowflake's notification subscription) and "dead-lettered", by email.
  `drill_stall_gcs` is for the stall drill only; never leave it true.
- Changing GCP infrastructure follows the Terraform rules above: `fmt`, `validate` and `plan`
  freely; every `apply` (the drill's included) needs the owner's OK in chat with the plan
  summary. The project, its billing link and the organization's roles are the owner's
  (`docs/runbooks/gcp.md`).
- Nothing in the path bills by the hour: it can stay up between demos. The Snowflake trial ends
  about 2027-01-08 (or at $400): then the stall alert opens on `lhs-gcs-notify-snowflake` while
  files arrive; destroy `terraform/gcp` or rebuild Snowflake (ADR 0047). Remind the owner.
- Dataflow runs only in a window (ADR 0053), like streaming: `beam_window` (default false)
  holds the worker's grants; opening and closing it are applies, and `scripts/beam_window.sh`'s
  start and drain each need the owner's OK. Remind the owner to drain and close; confirm nothing
  runs with `gcloud dataflow jobs list --region us-west1 --status active`. Beam's equality with
  `spend_by_minute` is per-minute totals (on-time plus late): the split depends on the engine.
- `sim stream --sink pubsub` stamps each message's `event_time` attribute (`updated_at` in ms,
  else its release time): Dataflow takes event time and its watermark only from an attribute.
- The freshness function (ADR 0055) runs hourly and is the one thing in the path on a clock
  (cents a month). It reaches AWS (`lhs-freshness`, trusted only by its service account's
  unique id), Snowflake (`LHS_FRESHNESS`, workload identity) and BigQuery with no key. Replay
  only days on or before AWS's newest `done/` marker, or every run is stale. The trial's end,
  or its credit running out early, is `snowflake_until` in `terraform.tfvars` (then Snowflake
  is retired, not an error). Set `freshness_paused = true` and apply before destroying
  `terraform/lakehouse`, or it alerts on a missing role.
- `LHS_WH` is an adaptive warehouse, billed per query with no idle time or 60 s minimum (found
  in slice 4); earlier estimates that assumed a standard X-Small are marked as corrected.
- Terraform here needs both `aws sso login --sso-session lhs` and `gcloud auth
  application-default login` (separate from `gcloud auth login`); both expire within a day.
- Tests: pytest, no network, no Google or Snowflake credentials (ADR 0035): fakes for the
  publisher, subscriber and readers.

## Working on Terraform and AWS

- Read `docs/s3-landing-design.md` and ADRs 0009-0012 first (and `docs/bronze-design.md` or
  `docs/silver-gold-design.md` for their resources). One build slice at a time, as for the
  simulator. Decisions recorded there are settled; if one looks wrong, say so instead of
  working around it.
- **Changing real infrastructure needs the owner's OK in chat, every time.** You may run
  `terraform fmt`, `validate`, `init` and `plan` freely. Never run `apply`, `destroy`,
  `import`, `state rm`/`state mv` or `force-unlock` without asking first and showing the plan
  summary (resources to add, change, destroy). Approval for one apply doesn't cover the next.
- `bootstrap` and `org` are never destroyed. The Terraform state bucket and the member account
  carry `lifecycle { prevent_destroy = true }`; never remove it. Only `lakehouse` is disposable
  (ADR 0012).
- Never use the root user, and never create IAM users or access keys. People use IAM Identity
  Center profiles; workloads use roles (ADR 0009). Don't handle passwords, MFA codes or payment
  details: account creation and anything in `docs/runbooks/` is done by the owner.
- Region is `us-west-2` only (an SCP enforces it in the member account). Global services such as
  IAM, Organizations and Billing are served from `us-east-1` regardless; that is expected.
- Versions: Terraform `>= 1.17` and the AWS provider pinned to a minor version (`~> X.Y`) in every
  root; commit `.terraform.lock.hcl`.
- Every root sets `default_tags` (`project = "lakehouse-showcase"`, `managed_by = "terraform"`,
  `root = "<bootstrap|org|lakehouse>"`).
- No secrets, account emails or real `*.tfvars` in git. Variables without safe defaults go in
  `example.tfvars` with placeholder values; the owner keeps the real `terraform.tfvars`.
- Plain resources and `locals` maps; no modules until a pattern repeats across roots.
- Least privilege: every policy names its buckets and actions; no `*` resources on data actions.
  Write policies with `aws_iam_policy_document` data sources, not JSON strings.
- AWS CLI profiles (from `aws configure sso`): `lhs-mgmt-admin`, `lhs-showcase-admin`,
  `lhs-showcase-readonly`, `lhs-simulator` (assumes `lhs-simulator-writer`), `lhs-dbt`,
  `lhs-reconcile` and `lhs-agent` (assume the roles of the same names). Roots in the
  member account use `lhs-mgmt-admin` for the state backend and `lhs-showcase-admin` for the
  provider. Use the read-only profile for looking around.
- Shell scripts: `bash` with `set -euo pipefail`, checked with `shellcheck`.
- **AWS MCP server and AWS skills.** The `aws-mcp` server runs with `--read-only`, which leaves
  only documentation, region-availability and skill tools; use it to check AWS docs instead of
  relying on memory. Read account state with the AWS CLI and the read-only profile. Never use the
  MCP or the CLI to create, change or delete resources:
  infrastructure changes go through Terraform, with the owner's OK, as above. Where an installed
  AWS skill's advice conflicts with this file, this file wins: sign in with the Identity Center
  profiles (`aws sso login --sso-session lhs`), not `aws login` or access keys; write Terraform,
  not CDK or CloudFormation; stay in `us-west-2`. The skills also describe AWS's newer
  "projects"/AWS Settings sign-up, which this organization doesn't use.

## Commands

```bash
cd simulator
uv sync                                   # install
uv run sim validate                       # validate the spec
uv run pytest                             # all tests
uv run ruff check . && uv run ruff format .
uv run sim backfill --scale 0.01 --as-of 2026-11-01 --out output
# replay landing days to Kafka (streaming slice 2), here to the local broker in kafka/
docker compose -f kafka/docker-compose.yml up -d
uv run sim stream --bootstrap 127.0.0.1:9092 --auth plaintext --create-only
uv run sim stream --bootstrap 127.0.0.1:9092 --auth plaintext --from 2026-10-15 --speed 0
uv run python kafka/check_order.py --day 2026-10-15 --landing output/landing
docker compose -f kafka/docker-compose.yml down -v
```

```bash
cd spark                                  # Java 17: brew install openjdk@17, then
export JAVA_HOME=/opt/homebrew/opt/openjdk@17   # (tests set this themselves)
uv sync                                   # install (pyspark 4.1.1, the simulator for test data)
scripts/fetch_jars.sh                     # once: cache the Iceberg jar (tests use no network)
uv run pytest                             # all tests (~35 s; generates a small landing tree)
uv run ruff check . && uv run ruff format .
uv run bronze backfill --landing ../simulator/output/landing --warehouse warehouse
uv run bronze day --date 2026-11-02 --landing ../simulator/output/landing --warehouse warehouse
# rows per table and landing day, real bronze tables (Glue) vs S3 landing, read-only credentials:
eval "$(aws configure export-credentials --profile lhs-showcase-readonly --format env)"
uv run bronze check --region us-west-2 --landing s3://lhs-<acct>-landing \
    --warehouse s3://lhs-<acct>-lakehouse/warehouse
# streamed landing days vs bronze, row for row (ADR 0033), same credentials:
uv run stream check --region us-west-2 --warehouse s3://lhs-<acct>-lakehouse/warehouse \
    --from 2026-10-15 --to 2026-10-21
```

```bash
cd dbt                                    # dbt-core 1.11 + dbt-athena, against Athena (needs AWS)
uv sync
export AWS_PROFILE=lhs-dbt LHS_ACCOUNT_ID=$(aws sts get-caller-identity --profile lhs-dbt --query Account --output text)
uv run dbt build                          # dev target: lhs_staging_dev, lhs_silver_dev
uv run dbt build --vars '{to_date: "2026-11-01"}'    # read landing days up to D (D9)
uv run dbt build --full-refresh           # backfill
uv run dbt run-operation fingerprint --args '{table: lhs_silver_dev.transactions_versions}'
uv run dbt run-operation fingerprint_all  # every silver and gold table of the target
uv run dbt run-operation maintain         # OPTIMIZE, VACUUM, data guards (D6)
uv run python scripts/gen_silver_yml.py   # after a spec change: regenerate silver and truth tests
uv run python scripts/gen_contracts.py    # after a _gold.yml change: regenerate contracts/gold/
uv run python scripts/gen_gold_pii.py     # after a pii change in the spec: regenerate gold_pii/
uv run python scripts/gen_gold_docs.py    # after a spec description change: regenerate gold's docs
uv run python ../scripts/contract_diff.py # before a commit: contract changes vs HEAD (ADR 0036)
# reconciliation (D7): truth tests under lhs-reconcile; reconcile_dev checks the _dev databases
AWS_PROFILE=lhs-reconcile uv run dbt build --target reconcile_dev --select tag:truth --no-populate-cache
uv run pytest                             # spec checks, no AWS
# the pipeline's command (D9): prod by default, DBT_TARGET=dev for the _dev databases
AWS_PROFILE=lhs-dbt ../scripts/dbt_run.sh day 2026-11-02     # also: backfill [D], maintain
AWS_PROFILE=lhs-reconcile ../scripts/dbt_run.sh reconcile
uv run ruff check . && uv run ruff format .
```

```bash
cd agent                                  # phase 4's agent (uv), see "Working on the agent"
uv sync
uv run pytest                             # fake Glue and Athena, no model, no network
uv run ruff check . && uv run ruff format .
# the evaluation (ADR 0046): the key as lhs-reconcile, runs as lhs-agent (cost tokens)
AWS_PROFILE=lhs-reconcile ../scripts/dbt_run.sh reconcile   # fresh truth copies first
uv run agent eval key                     # draws the questions, truth == gold or dropped
uv run agent eval run --arm all --cap 15  # the ablation; stops at the cap, resumes
uv run agent eval run --arm 3 --effort low --cap 15
uv run agent eval report                  # accuracy per arm and band, cost, failures
```

```bash
cd snowflake                              # phase 4 slice 5 (uv), see snowflake/README.md
uv sync
uv run pytest                             # no Snowflake, no AWS (the semantic view needs dbt parse)
uv run sf setup trust                     # then snowflake_trust in terraform.tfvars, apply (OK)
uv run sf setup objects && uv run sf semantic
uv run sf check                           # Snowflake's fingerprint == Athena's, every gold table
uv run sf pii                             # masked emails; lhs_gold_pii, silver, truth refused
uv run sf eval --cap 12                   # the key's questions through Cortex Analyst (credits)
```

```bash
cd gcp                                    # phase 5 (uv); the simulator's `gcp` extra for publishing
uv sync
uv run pytest                             # no network, no credentials
uv run ruff check . && uv run ruff format .
gcloud auth application-default login     # once; no keys (runbooks/gcp.md)
export LHS_GCP_PROJECT=<project_id>
# replay a day (from simulator/), then check it on both sides
(cd ../simulator && uv sync --extra gcp && \
  uv run sim stream --sink pubsub --project $LHS_GCP_PROJECT --create-only && \
  uv run sim stream --sink pubsub --project $LHS_GCP_PROJECT --from 2026-11-05 \
      --landing s3://lhs-<acct>-landing --speed 0)      # read-only AWS credentials
uv run gcp check --from 2026-11-05 --landing s3://lhs-<acct>-landing
uv run gcp refuse                         # bad messages refused at publish
uv run gcp dead-letter                    # a message BigQuery can't store, dead-lettered (alerts)
uv run gcp pipe-refusal                   # a file Snowflake's pipe refuses
uv run gcp stall-drill                    # with drill_stall_gcs = true applied (owner's OK)
(cd beam && uv sync && uv run pytest)     # slice 5's pipeline on the DirectRunner, no network
uv run gcp beam-check --job <name> --day 2026-12-07 --landing s3://lhs-<acct>-landing
cd ../snowflake && uv run sf gcp-reload '<file>' --dry-run   # recover a refused file
uv run sf setup freshness --subject <unique id>   # slice 4's service user (owner's OK)
```

```bash
cd airflow                                # uv project, the MWAA Serverless runtime's versions
uv sync
uv run pytest                             # no network (~3 s)
uv run ruff check . && uv run ruff format .
# runs (as lhs-showcase-admin); ARNs from `terraform output workflow_arns`
aws mwaa-serverless start-workflow-run --workflow-arn <lhs_backfill arn> \
    --override-parameters '{"as_of": "2026-11-12", "scale": "0.1"}'
aws mwaa-serverless list-task-instances --workflow-arn <arn> --run-id <run id>
AWS_PROFILE=lhs-showcase-admin local/run.sh   # local Airflow on 127.0.0.1:8080; then
docker compose -f local/docker-compose.yml down && rm local/.aws.env
```

```bash
aws sso login --sso-session lhs           # one login covers every lhs-* profile
cd terraform/<root>
terraform fmt -recursive && terraform validate
terraform init                            # backend in the management account's state bucket
terraform plan                            # safe; apply/destroy only with the owner's OK
# what it cost, read-only ($0.03 of Cost Explorer requests a run; see docs/cost.md)
scripts/cost_report.sh --from 2026-12-01 --to 2026-12-09
```

## Conventions

- Python 3.11+, type hints everywhere, ruff for lint and format (line length 100).
- Small modules with one responsibility (see the module table in the design doc).
- Tests: pytest, no network, each test well under a few seconds at scale 0.01.
- Never commit generated data (`output/`, `truth/`, `*.parquet` are gitignored) or Terraform
  state (`*.tfstate`, `.terraform/` are gitignored).
