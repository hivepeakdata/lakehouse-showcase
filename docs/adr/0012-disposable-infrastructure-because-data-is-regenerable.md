# ADR 0012: Disposable infrastructure, because the data is regenerable

- Status: Accepted
- Date: 2026-11-11

## Context

The plan says "deploy for demos, then tear down": the AWS stack should cost close to nothing
between demos. The cost of later phases is compute (Spark, warehouses, Kafka), but buckets that
can't be deleted make teardown partial, and a stack that is never rebuilt from scratch quietly
stops being rebuildable.

What makes teardown safe is what can be recreated. The simulator is deterministic: the same
seed, scale and spec give byte-identical landing, truth and state (ADR 0002, invariant 10). Every
byte in the data buckets (ADR 0010) can be regenerated in minutes. Terraform's own state cannot:
it is the record of what Terraform manages, and losing it leaves resources running that nothing
tracks.

## Decision

1. **The data buckets are disposable.** `landing`, `truth`, `ops` and later `lakehouse` have
   `force_destroy = true`, so `terraform destroy` on the `terraform/lakehouse` root removes them
   with their contents.
2. **Rebuilding is the recovery plan:** `terraform apply`, then a backfill and upload with the
   same seed. No backups of data buckets.
3. **No versioning on the data buckets.** Old versions add no recovery value for regenerable
   data, and reruns with `sync --delete` (ADR 0011) would pile up noncurrent copies. The
   lakehouse bucket follows the same rule: Iceberg keeps its own snapshots, and expiring them
   must actually free storage.
4. **Terraform state is the exception.** It lives in the management account (ADR 0009) in a
   bucket created by a separate `terraform/bootstrap` root, with versioning on, `force_destroy =
   false` and Terraform's lock file. That root and `terraform/org` are never destroyed.
5. **Encryption with S3-managed keys (SSE-S3)** on every bucket. Customer-managed KMS keys add
   per-request cost and key policies for synthetic data; revisit in phase 3 if a managed key is
   part of the governance story.
6. **The teardown is rehearsed.** A slice of the S3 phase destroys and rebuilds the stack and
   checks that the same object keys and sizes come back.

## Alternatives considered

- **Keep the stack running.** Simplest, and storage alone is cheap, but later phases add compute
  that bills by the hour, and an environment that is never rebuilt drifts from its code.
- **Versioning and lifecycle rules on every bucket.** The common default, and right for data that
  can't be recreated. Here it costs storage and adds settings while protecting nothing the seed
  doesn't already protect.
- **Back up the data buckets before teardown.** Pays to store copies of files the simulator can
  reproduce exactly.
- **Terraform state in the project account, destroyed with it.** One account fewer to think about,
  but then destroying the project could destroy the record of what exists, which is the one
  thing that must survive.

## Consequences

- Between demos the project's AWS cost is close to zero: the management account's state bucket,
  CloudTrail storage and nothing else.
- A demo starts with `terraform apply` and a backfill at the chosen scale; the scale table in the
  simulator design gives sizes (about 300 MB at 0.1, 3 GB at 1).
- `terraform destroy` on `lakehouse` is a routine command, not an emergency, and the slice that
  rehearses it keeps it working.
- The design depends on determinism. Any future source that isn't regenerable (real data, manual
  uploads) needs its own bucket with versioning, outside this rule.
