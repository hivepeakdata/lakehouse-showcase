# ADR 0028: S3 server access logs are kept as the cost evidence

- Status: Accepted by the owner, 2026-12-01
- Date: 2026-12-01

## Context

During the showcase week ([docs/showcase-week.md](../showcase-week.md)), S3 was $0.40 of the
$0.48 a day gross cost, almost all of it LIST requests. Cost Explorer showed the operation
(`ListBucket`), but not the bucket, the caller or the prefix, so the source was a guess, and a
first guess in the hiccup log was wrong.

S3 server access logging was turned on for every zone bucket on 2026-11-24 to find the source
(`terraform/lakehouse/s3_access_logs.tf`). The logs traced every request to `reconcile`'s Athena
reads of the truth tables, and then measured the two fixes: ADR 0024 (82,915 to about 34,000
truth LISTs a day) and ADR 0025 (to 9,819). Logging was added only to diagnose the cost; this
ADR decides whether it stays.

The owner advertises the showcase's low running cost, so the claim needs evidence that can be
checked again whenever the pipeline changes.

## Decision

1. **Server access logging stays on for every zone bucket** (`local.zones`). It is part of the
   stack, not a one-off.
2. **The logs go to their own bucket, `lhs-<acct>-s3logs`,** one prefix per zone, with
   date-partitioned keys (`<zone>/<acct>/us-west-2/<bucket>/YYYY/MM/DD/`), so one day of one
   bucket can be read alone. The logs bucket is not logged itself: each delivery would be logged
   again.
3. **The logs expire after 14 days.** They're for measuring a change over a few days, not an
   archive or an audit trail. CloudTrail management events, kept by the `org` root, remain the
   audit record.
4. **Delivery is granted by bucket policy** to `logging.s3.amazonaws.com` only, for this
   account's zone buckets (`aws:SourceArn` and `aws:SourceAccount`, the confused-deputy guard),
   because `BucketOwnerEnforced` disables the log-delivery ACL. The bucket uses SSE-S3, because
   log delivery doesn't support SSE-KMS default encryption on the target, and it denies
   insecure transport.
5. **No role reads the logs automatically.** They are analysed by hand with the read-only
   Identity Center profile when a cost question comes up. The logs bucket is part of the
   disposable `lakehouse` root and is force-destroyed with it (ADR 0012).

## Alternatives considered

- **Turn logging off now that the source is found:** saves about $0.02 a month and one bucket,
  but the next cost question would again start with a week of waiting for evidence.
- **CloudTrail S3 data events:** they also name the caller and the key, and arrive faster, but
  they bill per event: about $0.12 a day at the week's volume, as much as the whole stack costs
  now. They also need a trail and its bucket.
- **S3 request metrics in CloudWatch or S3 Storage Lens:** counts per bucket or prefix filter,
  but no caller and no prefix detail, so they would not have found `reconcile`. Request metrics
  also bill per metric.
- **Longer retention:** months of logs would allow longer comparisons, but the ADRs record the
  measured numbers, and storage would grow with every day kept.

## Consequences

- **Cost: about $0.02 a month.** Delivery is free; storage bills. At 14 days the bucket holds
  about 178,000 small objects, 737 MB (measured 2026-12-01), and stays near that size. Reading
  the logs bills a few GETs when they are downloaded for an analysis.
- Delivery is best effort and arrives within hours, not seconds: good for daily totals and
  before/after comparisons, not for real-time alerting or exact billing.
- Each line names the requester's role ARN and the key or prefix requested. That is harmless
  here (no personal data in the keys), and the bucket is private to the account.
- A rebuilt stack starts with empty logs; a measurement must wait a day after a rebuild.
- One more bucket and eight logging configurations in `terraform/lakehouse`.
