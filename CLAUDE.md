# Lakehouse Showcase

Portfolio project: a lakehouse on AWS for a simulated expense-management product.
Simulator → S3 landing (parquet) → PySpark bronze (Iceberg) → dbt silver/gold (Iceberg) → queried
from Snowflake, Databricks and MotherDuck. Orchestrated by Airflow, provisioned by Terraform.

The owner must be able to explain every design choice in interviews. When you make a non-obvious
choice, say why in the PR/commit description, and propose an ADR in `docs/adr/` for significant ones.

## Layout

```
simulator/        Python data simulator (uv project), complete
  config/platforms.yml   the spec: tables, columns, volumes, distributions (source of truth)
  src/expense_sim/       package
  tests/                 spec tests + invariant tests
terraform/        AWS infrastructure  ← current focus (S3 landing phase)
  bootstrap/             management account: the Terraform state bucket. Never destroyed.
  org/                   management account: member account, Identity Center, SCPs, CloudTrail,
                         budget. Never destroyed.
  lakehouse/             member account: buckets and workload roles. Destroyed after demos.
scripts/          sim_run.sh: run the simulator and upload to S3 (ADR 0011)
docs/
  simulator-design.md    design and build slices for the simulator
  s3-landing-design.md   design and build slices for S3 landing and Terraform
  runbooks/              manual steps Terraform can't do (AWS account set-up)
  adr/                   architecture decision records
(later) spark/, dbt/, airflow/
```

The simulator is complete. Change it only to fix a bug or when a later phase needs something, and
then follow "Working on the simulator" below.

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

## Working on Terraform and AWS

- Read `docs/s3-landing-design.md` and ADRs 0009-0012 first. One build slice at a time, as for the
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
- Region is `us-east-1` only (an SCP enforces it in the member account).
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
  `lhs-showcase-readonly`, and `lhs-simulator` (assumes `lhs-simulator-writer`). Roots in the
  member account use `lhs-mgmt-admin` for the state backend and `lhs-showcase-admin` for the
  provider. Use the read-only profile for looking around.
- Shell scripts: `bash` with `set -euo pipefail`, checked with `shellcheck`.

## Commands

```bash
cd simulator
uv sync                                   # install
uv run sim validate                       # validate the spec
uv run pytest                             # all tests
uv run ruff check . && uv run ruff format .
uv run sim backfill --scale 0.01 --as-of 2026-11-01 --out output
```

```bash
aws sso login --sso-session lhs           # one login covers every lhs-* profile
cd terraform/<root>
terraform fmt -recursive && terraform validate
terraform init                            # backend in the management account's state bucket
terraform plan                            # safe; apply/destroy only with the owner's OK
```

## Conventions

- Python 3.11+, type hints everywhere, ruff for lint and format (line length 100).
- Small modules with one responsibility (see the module table in the design doc).
- Tests: pytest, no network, each test well under a few seconds at scale 0.01.
- Never commit generated data (`output/`, `truth/`, `*.parquet` are gitignored) or Terraform
  state (`*.tfstate`, `.terraform/` are gitignored).
