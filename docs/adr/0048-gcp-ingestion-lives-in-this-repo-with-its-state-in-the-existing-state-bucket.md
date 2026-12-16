# ADR 0048: GCP ingestion lives in this repo, with its state in the existing state bucket

- Status: Accepted, 2026-12-16 (phase 5 D1, option B; built and applied in slice 1)
- Date: 2026-12-16

## Context

Phase 5 puts the same `transactions` events on Google Cloud: Pub/Sub into BigQuery, and later
into Snowflake through Cloud Storage. The events and their Avro contract come from
`simulator/config/platforms.yml` (ADR 0041), and the repo's first rule is that the spec is the
one source. D1 asked where the GCP code and infrastructure should live: a separate repository,
or this one in folders of its own.

## Decision

1. **This repository, in its own folders.**
   - `gcp/` is a uv project (`lhs_gcp`): `gcp check` and `gcp refuse`. It is the only project
     that imports BigQuery's client, as `spark/glue/` is the only Glue-aware code.
   - The producer stays in the simulator: `sim stream --sink pubsub`, with the Pub/Sub client as
     an optional extra (`uv sync --extra gcp`) that a plain `uv sync` leaves out.
   - `terraform/gcp` is a new root, disposable like `lakehouse` (ADR 0012).
   - `docs/runbooks/gcp.md` holds the steps Terraform can't do: the organization, the project,
     billing, credentials.
2. **Terraform reads the generated contract in place.** `terraform/gcp` passes
   `contracts/kafka/lhs.transactions.v2.avsc` to the Pub/Sub schema with `file()`, and derives
   the BigQuery table's columns from the same file. A test in `gcp/` checks that the path
   Terraform reads is the simulator's `SCHEMA_PATH`.
3. **The state lives in the existing S3 state bucket, under its own key**
   (`gcp/terraform.tfstate`), with the same lock file and the `lhs-mgmt-admin` profile as the
   other roots. Terraform's S3 backend works whatever the provider, so there is one state store
   and one way to lock it.
4. **One project, `us-west1`** (Oregon, nearest `us-west-2`). The project is the owner's,
   created by hand under the owner's organization (ADR 0049). Terraform manages everything inside
   it, with the `google` provider pinned to a minor version (`~> 8.12`) and `default_labels`
   (`project`, `managed_by`, `root = gcp`) in place of `default_tags`.

## Alternatives considered

- **A separate repository:** a cleaner boundary for a GCP team. It would have to copy the spec
  or the schema, and lose the point of the phase: one contract feeding two clouds.
- **State in a GCS bucket:** the native choice for a GCP-only team. Here it would be a second
  state store, with its own bootstrap and its own lock, for one small root.
- **The producer in `gcp/`:** the fallback if the Pub/Sub client had clashed with the
  simulator's pins. It didn't (phase 5 D4's verify item), and keeping the sink beside the Kafka
  sink keeps pacing, shuffling and day selection in one place.

## Production answer

Usually a repository per platform team, with the contract published as a versioned artifact
(a package or a schema registry) that each repository pins, and each cloud's state in that
cloud's own backend. A monorepo like this one is the answer when one team owns the contract and
both pipelines.

## Consequences

- Terraform for GCP needs an AWS login: `terraform init` reads state through `lhs-mgmt-admin`.
- A contract change reaches Kafka and Pub/Sub from the same regenerated file. Pub/Sub's rule on
  revisions differs from the Glue registry's (ADR 0051).
- CI covers `gcp/` in the Python matrix and `terraform/gcp` in `validate`, still with no cloud
  credentials (ADR 0035).
