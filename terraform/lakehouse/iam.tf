# Workload roles (ADR 0009, item 4). Later phases add bronze, test and engine roles here.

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
