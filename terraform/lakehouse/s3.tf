# One bucket per zone, named lhs-<account id>-<zone> (ADR 0010). All of them hold regenerable data,
# so they are force-destroyed and unversioned (ADR 0012). The lakehouse bucket is the Iceberg
# warehouse; Iceberg keeps its own snapshots, so S3 versioning stays off there too.

# Tag values allow letters, digits, spaces and + - = . _ : / @ only (no semicolons or commas).
locals {
  zones = {
    landing   = "Corrupted daily batches - bronze reads this"
    truth     = "Clean batches - only tests may read this"
    ops       = "Simulator state under state/ and Glue job code under jobs/"
    lakehouse = "Iceberg warehouse - bronze tables under warehouse/lhs_bronze.db/"
  }

  bucket_names = { for zone in keys(local.zones) : zone => "lhs-${var.showcase_account_id}-${zone}" }
}

resource "aws_s3_bucket" "zone" {
  for_each = local.zones

  bucket        = local.bucket_names[each.key]
  force_destroy = true

  tags = {
    zone    = each.key
    purpose = each.value
  }
}

# ACLs off: the bucket owner owns every object.
resource "aws_s3_bucket_ownership_controls" "zone" {
  for_each = local.zones

  bucket = aws_s3_bucket.zone[each.key].id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_public_access_block" "zone" {
  for_each = local.zones

  bucket = aws_s3_bucket.zone[each.key].id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "zone" {
  for_each = local.zones

  bucket = aws_s3_bucket.zone[each.key].id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# No versioning resource on purpose: unversioned is the default, and old versions would only pile
# up under `sync --delete` (ADR 0012). Killed uploads leave incomplete multipart uploads that
# bill silently, so those are cleaned up after a week.
resource "aws_s3_bucket_lifecycle_configuration" "zone" {
  for_each = local.zones

  bucket = aws_s3_bucket.zone[each.key].id

  rule {
    id     = "abort-incomplete-multipart-uploads"
    status = "Enabled"

    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }
}

data "aws_iam_policy_document" "zone" {
  for_each = local.zones

  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]
    resources = [
      aws_s3_bucket.zone[each.key].arn,
      "${aws_s3_bucket.zone[each.key].arn}/*",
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

resource "aws_s3_bucket_policy" "zone" {
  for_each = local.zones

  bucket = aws_s3_bucket.zone[each.key].id
  policy = data.aws_iam_policy_document.zone[each.key].json

  depends_on = [aws_s3_bucket_public_access_block.zone]
}
