# Phase 5 slice 4 (ADR 0055): lhs-freshness, the role the GCP freshness function assumes to read
# AWS's progress, the done/<D> markers (ADR 0023). No key on either side: the function presents
# its Google service account's ID token, and STS AssumeRoleWithWebIdentity checks it against
# this trust.
#
# Google is a provider AWS federates with natively (Principal "accounts.google.com"), so there is
# no aws_iam_openid_connect_provider. For a service account's ID token, which sets the authorized
# party (azp), AWS maps the claims to three condition keys (IAM's condition-key reference and
# AWS's "Access AWS using a Google Cloud Platform native workload identity", read 2026-12-16;
# phase 5 design, "As built: slice 4"):
#
#   accounts.google.com:aud  = the token's azp: the service account's unique id
#   accounts.google.com:sub  = the token's sub: the service account's unique id
#   accounts.google.com:oaud = the token's aud: the audience the function asked for
#
# All three are pinned. sub alone names the account; aud (azp) says the account requested the
# token itself; oaud says it was minted for this use, so a token the same account minted for
# Snowflake (audience snowflakecomputing.com) can't assume the role. The unique id is numeric
# and never reused, unlike the email, which a deleted and recreated account would get again.
#
# The values come from terraform/gcp's output freshness_trust into the owner's terraform.tfvars
# as gcp_freshness, as snowflake_trust is carried. While it is null the role doesn't exist.

variable "gcp_freshness" {
  type = object({
    subject  = string # the service account's unique id (terraform/gcp output freshness_trust)
    audience = string # the audience the function requests (lhs-freshness-aws)
  })
  default     = null
  description = "The GCP freshness function's identity (phase 5 slice 4), from terraform/gcp's output freshness_trust; null = no role. Kept in terraform.tfvars."

  validation {
    condition     = var.gcp_freshness == null || can(regex("^[0-9]{10,30}$", var.gcp_freshness.subject))
    error_message = "gcp_freshness.subject is the service account's numeric unique id, not its email."
  }
}

locals {
  freshness_enabled = var.gcp_freshness != null
  done_prefix       = "airflow/done/"
}

data "aws_iam_policy_document" "freshness_trust" {
  count = local.freshness_enabled ? 1 : 0

  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = ["accounts.google.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "accounts.google.com:sub"
      values   = [var.gcp_freshness.subject]
    }

    condition {
      test     = "StringEquals"
      variable = "accounts.google.com:aud"
      values   = [var.gcp_freshness.subject]
    }

    condition {
      test     = "StringEquals"
      variable = "accounts.google.com:oaud"
      values   = [var.gcp_freshness.audience]
    }
  }
}

resource "aws_iam_role" "freshness" {
  count = local.freshness_enabled ? 1 : 0

  name                 = "lhs-freshness"
  description          = "Phase 5 slice 4: the GCP freshness function lists the done/ markers, nothing else; assumed with a Google service account's ID token (ADR 0055)"
  assume_role_policy   = data.aws_iam_policy_document.freshness_trust[0].json
  max_session_duration = 3600
}

# List the marker keys under ops/airflow/done/. Not GetObject: a marker's name is the day, and
# its content (the Airflow run id) isn't needed. Nothing else in ops, no other bucket.
data "aws_iam_policy_document" "freshness" {
  statement {
    sid       = "ListDoneMarkers"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.zone["ops"].arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = [local.done_prefix, "${local.done_prefix}*"]
    }
  }
}

resource "aws_iam_role_policy" "freshness" {
  count = local.freshness_enabled ? 1 : 0

  name   = "freshness-list-done"
  role   = aws_iam_role.freshness[0].id
  policy = data.aws_iam_policy_document.freshness.json
}

output "freshness_role_arn" {
  description = "lhs-freshness: the GCP freshness function lists ops/airflow/done/ (ADR 0055); null until gcp_freshness is set."
  value       = local.freshness_enabled ? aws_iam_role.freshness[0].arn : null
}
