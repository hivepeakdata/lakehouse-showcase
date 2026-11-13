# Workload roles (ADR 0009, item 4). Later phases add test and engine roles here.

# --- lhs-simulator-writer (ADR 0011) --------------------------------------------------------
# Used by scripts/sim_run.sh, locally through the lhs-simulator CLI profile and later by Airflow,
# so the permissions are exercised before the scheduler exists.

# Who may assume it: the account's Identity Center administrator role. SSO role names carry a
# generated suffix, so the trust matches the principal ARN by pattern instead of naming the role.
# Airflow's role is added when Airflow exists.
data "aws_iam_policy_document" "simulator_writer_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::${var.showcase_account_id}:root"]
    }

    condition {
      test     = "ArnLike"
      variable = "aws:PrincipalArn"
      values = [
        "arn:aws:iam::${var.showcase_account_id}:role/aws-reserved/sso.amazonaws.com/${var.region}/AWSReservedSSO_AdministratorAccess_*",
      ]
    }
  }
}

resource "aws_iam_role" "simulator_writer" {
  name               = "lhs-simulator-writer"
  description        = "Uploads simulator output to landing, truth and ops/state (ADR 0011)"
  assume_role_policy = data.aws_iam_policy_document.simulator_writer_trust.json
}

# Landing and truth: whole buckets. Ops: only state/. No bucket-level actions (policy, ACL,
# encryption, delete bucket) and nothing outside these three buckets.
data "aws_iam_policy_document" "simulator_writer" {
  statement {
    sid       = "ListLandingAndTruth"
    effect    = "Allow"
    actions   = ["s3:ListBucket", "s3:ListBucketMultipartUploads"]
    resources = [aws_s3_bucket.zone["landing"].arn, aws_s3_bucket.zone["truth"].arn]
  }

  statement {
    sid       = "ListOpsState"
    effect    = "Allow"
    actions   = ["s3:ListBucket", "s3:ListBucketMultipartUploads"]
    resources = [aws_s3_bucket.zone["ops"].arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["state", "state/*"]
    }
  }

  statement {
    sid    = "ReadWriteObjects"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:AbortMultipartUpload",
      "s3:ListMultipartUploadParts",
    ]
    resources = [
      "${aws_s3_bucket.zone["landing"].arn}/*",
      "${aws_s3_bucket.zone["truth"].arn}/*",
      "${aws_s3_bucket.zone["ops"].arn}/state/*",
    ]
  }
}

resource "aws_iam_role_policy" "simulator_writer" {
  name   = "simulator-writer"
  role   = aws_iam_role.simulator_writer.id
  policy = data.aws_iam_policy_document.simulator_writer.json
}

# --- lhs-bronze (bronze design D7) -------------------------------------------------------------
# Used by the bronze Glue jobs: read landing, write bronze tables, read its own code. No truth
# (ADR 0010).

# Only Glue, only for this account's bronze jobs (confused-deputy protection).
data "aws_iam_policy_document" "bronze_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [var.showcase_account_id]
    }

    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values   = ["arn:aws:glue:${var.region}:${var.showcase_account_id}:job/lhs-bronze-*"]
    }
  }
}

resource "aws_iam_role" "bronze" {
  name               = "lhs-bronze"
  description        = "Bronze Glue jobs: landing to Iceberg tables in lhs_bronze"
  assume_role_policy = data.aws_iam_policy_document.bronze_trust.json
}

data "aws_iam_policy_document" "bronze" {
  # Landing is read whole: it holds only landing data, and Spark's S3 client lists folders.
  statement {
    sid       = "ListLanding"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.zone["landing"].arn]
  }

  statement {
    sid       = "ReadLanding"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.zone["landing"].arn}/*"]
  }

  # Bronze tables only. Delete is for overwrites, snapshot expiry and orphan-file removal.
  statement {
    sid       = "ListBronzeWarehouse"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.zone["lakehouse"].arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = [local.bronze_prefix, "${local.bronze_prefix}/*"]
    }
  }

  statement {
    sid    = "ReadWriteBronzeWarehouse"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:AbortMultipartUpload",
    ]
    resources = ["${aws_s3_bucket.zone["lakehouse"].arn}/${local.bronze_prefix}/*"]
  }

  # The job's script, code zip and spec.
  statement {
    sid       = "ReadJobCode"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.zone["ops"].arn}/${local.jobs_prefix}/*"]
  }

  # Iceberg's Glue catalog: load, create and commit tables in lhs_bronze only (a commit is an
  # UpdateTable that swaps the metadata location). No DeleteTable: nothing drops a bronze table.
  statement {
    sid    = "BronzeCatalog"
    effect = "Allow"
    actions = [
      "glue:GetDatabase",
      "glue:GetTable",
      "glue:GetTables",
      "glue:CreateTable",
      "glue:UpdateTable",
    ]
    resources = [
      "arn:aws:glue:${var.region}:${var.showcase_account_id}:catalog",
      aws_glue_catalog_database.bronze.arn,
      "arn:aws:glue:${var.region}:${var.showcase_account_id}:table/${local.bronze_db}/*",
    ]
  }

  # Its own two log groups (Glue may try to create them; they already exist).
  statement {
    sid    = "WriteOwnLogs"
    effect = "Allow"
    actions = [
      "logs:CreateLogGroup",
      "logs:CreateLogStream",
      "logs:PutLogEvents",
      "logs:DescribeLogStreams",
    ]
    resources = flatten([
      for g in aws_cloudwatch_log_group.bronze : [g.arn, "${g.arn}:log-stream:*"]
    ])
  }
}

resource "aws_iam_role_policy" "bronze" {
  name   = "bronze"
  role   = aws_iam_role.bronze.id
  policy = data.aws_iam_policy_document.bronze.json
}
