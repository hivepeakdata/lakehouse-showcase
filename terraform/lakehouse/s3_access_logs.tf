# S3 server access logs for every zone bucket, to trace request charges. The showcase week
# (docs/showcase-week.md) measured ~76,000 ListBucket requests a day, steady whether or not the
# chain ran, and Cost Explorer can't say which bucket or caller. Access logs can: each line names
# the bucket, the requester's ARN, the operation, the key or prefix and the user agent.
#
# Why access logs and not CloudTrail data events: log delivery is free (only storage bills, a few
# MB a day here), while data events at this volume cost about $0.12 a day and need a trail and
# its bucket. CloudTrail is the fallback if the requester column turns out unclear.
#
# The logs go to their own bucket, outside local.zones: a bucket can't usefully log to itself
# (every delivery would be logged again), and this one isn't a data zone. Same name pattern
# (ADR 0010), force-destroyed with the stack (ADR 0012). SSE-S3, because access-log delivery
# doesn't support SSE-KMS default encryption on the target.

locals {
  access_logs_bucket_name = "lhs-${var.showcase_account_id}-s3logs"
  access_logs_days        = 14
}

resource "aws_s3_bucket" "access_logs" {
  bucket        = local.access_logs_bucket_name
  force_destroy = true

  tags = {
    zone    = "s3logs"
    purpose = "S3 server access logs of the zone buckets - one prefix per zone"
  }
}

resource "aws_s3_bucket_ownership_controls" "access_logs" {
  bucket = aws_s3_bucket.access_logs.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_public_access_block" "access_logs" {
  bucket = aws_s3_bucket.access_logs.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "access_logs" {
  bucket = aws_s3_bucket.access_logs.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# Logs are for a look of a few days, not an archive.
resource "aws_s3_bucket_lifecycle_configuration" "access_logs" {
  bucket = aws_s3_bucket.access_logs.id

  rule {
    id     = "expire-access-logs"
    status = "Enabled"

    filter {}

    expiration {
      days = local.access_logs_days
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }
}

# With BucketOwnerEnforced, delivery is granted by bucket policy (not the log-delivery ACL), to
# the logging service only, and only for this account's zone buckets (confused-deputy guard).
data "aws_iam_policy_document" "access_logs" {
  statement {
    sid       = "AllowS3LogDelivery"
    effect    = "Allow"
    actions   = ["s3:PutObject"]
    resources = ["${aws_s3_bucket.access_logs.arn}/*"]

    principals {
      type        = "Service"
      identifiers = ["logging.s3.amazonaws.com"]
    }

    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values   = [for zone in keys(local.zones) : aws_s3_bucket.zone[zone].arn]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [var.showcase_account_id]
    }
  }

  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]
    resources = [
      aws_s3_bucket.access_logs.arn,
      "${aws_s3_bucket.access_logs.arn}/*",
    ]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_s3_bucket_policy" "access_logs" {
  bucket = aws_s3_bucket.access_logs.id
  policy = data.aws_iam_policy_document.access_logs.json

  depends_on = [aws_s3_bucket_public_access_block.access_logs]
}

# One prefix per zone, with date-partitioned keys (<zone>/<acct>/us-west-2/<bucket>/YYYY/MM/DD/),
# so an Athena query can read a single day of a single bucket.
resource "aws_s3_bucket_logging" "zone" {
  for_each = local.zones

  bucket        = aws_s3_bucket.zone[each.key].id
  target_bucket = aws_s3_bucket.access_logs.id
  target_prefix = "${each.key}/"

  target_object_key_format {
    partitioned_prefix {
      partition_date_source = "EventTime"
    }
  }

  depends_on = [aws_s3_bucket_policy.access_logs]
}
