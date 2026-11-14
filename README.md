# Lakehouse Showcase

An end-to-end lakehouse on AWS built around a simulated expense-management product
(corporate cards, budgets, card transactions).

**Phase 1 (in progress): batch lakehouse**

1. **Simulator**: a Python simulator that steps through days and emits realistic, deliberately
   messy daily batches (inserts and updates) as parquet. [Design](docs/simulator-design.md)
2. **Landing**: parquet in S3, partitioned by table and date. [Design](docs/s3-landing-design.md)
3. **Bronze**: PySpark (Glue jobs) keeps raw history in Apache Iceberg tables (Glue catalog), one
   partition per landing day. [Design](docs/bronze-design.md)
4. **Silver/Gold**: dbt models build cleaned, conformed and reporting tables, also in Iceberg
5. **Query anywhere**: Snowflake, Databricks and MotherDuck read the same Iceberg tables
6. **Orchestration and infra**: Airflow (with Cosmos for dbt) and Terraform

**Phase 2:** streaming card authorizations through Kafka and Spark Structured Streaming.
**Phase 3:** CI, data contracts, governance (PII masking), cost write-up.

Decisions are recorded in [docs/adr](docs/adr).

## Bringing the AWS stack up and down

The AWS side is three Terraform roots ([design](docs/s3-landing-design.md)). `bootstrap` (the
state bucket) and `org` (the member account, Identity Center, SCPs, CloudTrail, budget) are set up
once and never destroyed. `lakehouse` (the data buckets and the simulator's writer role) is
disposable: every byte in it can be regenerated from the simulator's seed
([ADR 0012](docs/adr/0012-disposable-infrastructure-because-data-is-regenerable.md)).

One-time set-up: follow [the runbook](docs/runbooks/aws-account-setup.md), then copy
`example.backend.hcl` to `backend.hcl` and `example.tfvars` to `terraform.tfvars` in each root and
fill them in (both are gitignored).

**Up** (a few minutes for Terraform, about 6 minutes for a scale 0.1 backfill):

```bash
aws sso login --sso-session lhs
cd terraform/lakehouse
terraform init -backend-config=backend.hcl
terraform apply
cd ../..
scripts/sim_run.sh backfill --scale 0.1 --as-of 2026-11-01
scripts/sim_run.sh day 2026-11-02            # then one call per further day
# bronze: one backfill over all of landing (~9 min at scale 0.1), then a day run per further day
aws glue start-job-run --profile lhs-showcase-admin --region us-west-2 --job-name lhs-bronze-backfill
aws glue start-job-run --profile lhs-showcase-admin --region us-west-2 --job-name lhs-bronze-day \
    --arguments '{"--landing-date":"2026-11-04"}'
# maintenance after the backfill, then monthly (D6); retention can be overridden per run
aws glue start-job-run --profile lhs-showcase-admin --region us-west-2 --job-name lhs-bronze-maintenance
```

`sim_run.sh` runs the simulator locally, replaces each day's folder in the landing and truth
buckets, and pushes the simulator's state to the ops bucket last, so a failed run can simply be
rerun ([ADR 0011](docs/adr/0011-upload-replaces-each-days-folder-and-pushes-state-last.md)).

**dbt profiles** (silver and gold; the roles exist once `terraform/lakehouse` is applied). dbt
runs with whichever role the caller's credentials are: `lhs-dbt` for the pipeline, `lhs-reconcile`
only for the truth tests ([ADR 0017](docs/adr/0017-reconciliation-reads-truth-through-a-test-only-role-and-dbt-target.md)).
Add to `~/.aws/config`, like `lhs-simulator` in the runbook (step 10):

```ini
[profile lhs-dbt]
role_arn = arn:aws:iam::<showcase_account_id>:role/lhs-dbt
source_profile = lhs-showcase-admin
region = us-west-2

[profile lhs-reconcile]
role_arn = arn:aws:iam::<showcase_account_id>:role/lhs-reconcile
source_profile = lhs-showcase-admin
region = us-west-2
```

**Down** (removes the buckets with their contents and the writer role; the account, sign-in,
guardrails and Terraform state stay):

```bash
cd terraform/lakehouse
terraform destroy
```

Bringing it back up with the same commands gives the same bucket names and, because the
simulator is deterministic, the same files (same keys and sizes; checked in the landing slice 4
drill), and the bronze backfill gives the same rows (same row counts and data-column checksums
in all 8 tables; checked in the bronze slice 4 drill).

If the first `sim_run.sh` after a rebuild fails with `InvalidClientTokenId`, the CLI is reusing
a cached session for the old writer role (a recreated role gets a new internal id). Delete the
`~/.aws/cli/cache` file that mentions `lhs-simulator-writer`, or wait for it to expire.
