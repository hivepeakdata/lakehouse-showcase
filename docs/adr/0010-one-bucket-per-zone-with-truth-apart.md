# ADR 0010: One bucket per zone, with truth kept apart from the pipeline

- Status: Accepted
- Date: 2026-11-11

## Context

The simulator writes three trees: landing (the corrupted daily batches bronze reads), truth (the
same batches, clean) and state (the snapshots `sim day` needs, ADR 0007). Later phases add the
Iceberg warehouse for bronze, silver and gold. All of it moves to S3 in the
`lakehouse-showcase` account (ADR 0009).

Different jobs need different access: the simulator writes landing, truth and state; bronze
reads landing and writes the warehouse; only tests should ever see truth. The zones also want
different settings: Terraform's state needs versioning, the regenerable data does not
(ADR 0012).

Truth exists so that tests can check the pipeline's output. If a pipeline job could read it,
silver could be built from truth instead of from landing and every reconciliation test would
pass for the wrong reason.

## Decision

1. **One bucket per zone**, named `lhs-<account id>-<zone>`: `landing`, `truth` and `ops` (for
   simulator state) now, `lakehouse` (the Iceberg warehouse) in the bronze phase. Terraform's
   state bucket lives in the management account (ADR 0009). The account id makes names globally
   unique without random suffixes, so a destroy and re-apply gets the same names back.
2. **Object keys mirror the local trees below the zone folder**:
   `output/landing/expense_product/transactions/dt=2026-11-01/part-00000.parquet` becomes
   `s3://lhs-<account id>-landing/expense_product/transactions/dt=2026-11-01/part-00000.parquet`.
   The bucket name already carries the zone, so the key drops it.
3. **Access is granted per bucket.** The simulator writer gets the landing, truth and ops
   buckets; bronze will get landing (read) and lakehouse (write); a test role will get truth and
   lakehouse (read). No pipeline role (bronze, silver, gold) is ever given truth.
4. **Truth is uploaded**, so the reconciliation tests (silver against truth's latest version of
   each row) can run from Airflow or CI, not only from a laptop.
5. **Every bucket** blocks public access, uses S3-managed encryption (SSE-S3) and has ACLs
   disabled (bucket owner enforced). Terraform states these explicitly even where they are
   already AWS defaults, so the intent is reviewable.

## Alternatives considered

- **One bucket with prefixes** (`landing/`, `truth/`, `state/`, `warehouse/`). Fewer resources,
  but access has to be written as prefix conditions inside one policy, which is easier to get
  wrong and harder to review, and bucket-wide settings like versioning and lifecycle can't
  differ by zone.
- **Truth kept local.** Simpler, but reconciliation could then only run on the owner's laptop.
- **Truth in the ops bucket under a prefix.** Saves a bucket, but "nothing in the pipeline can
  read truth" becomes a prefix rule instead of the absence of a grant.
- **Random suffixes on bucket names.** The usual way to avoid global name collisions, but the
  names change on every rebuild, and configuration that refers to them (engine set-up, docs)
  would drift.

## Consequences

- The bucket list in the console shows the architecture: raw input, clean reference, operational
  state, managed tables.
- Each later role is a short policy naming whole buckets, which is easy to review and to explain.
- The silver phase can prove its cleaning works by comparing against truth, and the comparison
  is trustworthy because the pipeline never had access to the answer.
- Four buckets to manage instead of one; Terraform handles them from a single map of zone
  settings.
