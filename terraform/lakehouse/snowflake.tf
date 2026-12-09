# Snowflake (docs/phase4-design.md D8, slice 5; ADR 0047): lhs-snowflake is the role Snowflake's
# own AWS principal assumes, with an external ID, to read masked lhs_gold through the Glue
# Iceberg REST catalog (the catalog integration) and gold's files (the external volume). No key
# exists on our side (ADR 0009). Like lhs-agent it reads lhs_gold only: not silver, not
# lhs_stream, not lhs_gold_pii, not truth, no _dev twins, and it writes nothing (D8: Snowflake,
# like every engine outside AWS, sees masked PII only, ADR 0038).
#
# Snowflake generates the catalog integration's external ID and names its IAM user only after the
# integration exists (DESCRIBE CATALOG INTEGRATION / EXTERNAL VOLUME), so the trust is a variable
# in the owner's terraform.tfvars, printed by `sf setup` (snowflake/README.md). While it is null
# the role doesn't exist; the integration can still be created first, since the role's ARN is
# fixed by its name.

variable "snowflake_trust" {
  type = object({
    iam_user_arns = list(string) # GLUE/API_AWS_IAM_USER_ARN and STORAGE_AWS_IAM_USER_ARN
    external_ids  = list(string) # the catalog integration's and the external volume's
  })
  default     = null
  description = "Snowflake's IAM user(s) and external IDs for lhs-snowflake (phase 4 slice 5), from `sf setup`; null = no role. Kept in terraform.tfvars, never in git."

  validation {
    condition = var.snowflake_trust == null || (
      length(var.snowflake_trust.iam_user_arns) > 0 && length(var.snowflake_trust.external_ids) > 0 &&
      alltrue([for a in var.snowflake_trust.iam_user_arns : can(regex("^arn:aws:iam::[0-9]{12}:user/", a))])
    )
    error_message = "snowflake_trust needs Snowflake's IAM user ARN(s) (arn:aws:iam::<12 digits>:user/...) and at least one external ID."
  }
}

locals {
  snowflake_enabled = var.snowflake_trust != null
  snowflake_db      = "lhs_gold"
  snowflake_prefix  = "warehouse/${local.snowflake_db}" # "/" after it below keeps lhs_gold_pii and _dev out
}

data "aws_iam_policy_document" "snowflake_trust" {
  count = local.snowflake_enabled ? 1 : 0

  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "AWS"
      identifiers = var.snowflake_trust.iam_user_arns
    }

    condition {
      test     = "StringEquals"
      variable = "sts:ExternalId"
      values   = var.snowflake_trust.external_ids
    }
  }
}

resource "aws_iam_role" "snowflake" {
  count = local.snowflake_enabled ? 1 : 0

  name               = "lhs-snowflake"
  description        = "Snowflake (trial, phase 4 slice 5): read masked lhs_gold through the Glue Iceberg REST catalog and gold's files; assumed by Snowflake's principal with an external ID (ADR 0047)"
  assume_role_policy = data.aws_iam_policy_document.snowflake_trust[0].json
}

data "aws_iam_policy_document" "snowflake" {
  # The Iceberg REST catalog's read actions (Snowflake's Glue REST page): GetCatalog for the
  # endpoint, then the database and its tables. GetDatabases lists only what the role may open.
  statement {
    sid     = "ReadGoldCatalog"
    effect  = "Allow"
    actions = ["glue:GetCatalog", "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables"]
    resources = [
      local.glue_catalog_arn,
      aws_glue_catalog_database.dbt[local.snowflake_db].arn,
      "${local.glue_table_arn}/${local.snowflake_db}/*",
    ]
  }

  # The external volume's read actions (Snowflake's S3 external volume page), on gold's prefix.
  statement {
    sid       = "BucketLocation"
    effect    = "Allow"
    actions   = ["s3:GetBucketLocation"]
    resources = [aws_s3_bucket.zone["lakehouse"].arn]
  }

  statement {
    sid       = "ListGold"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.zone["lakehouse"].arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["${local.snowflake_prefix}/", "${local.snowflake_prefix}/*"]
    }
  }

  statement {
    sid       = "ReadGoldFiles"
    effect    = "Allow"
    actions   = ["s3:GetObject", "s3:GetObjectVersion"]
    resources = ["${aws_s3_bucket.zone["lakehouse"].arn}/${local.snowflake_prefix}/*"]
  }

  # ADR 0038's engine denies, so no later Allow can open raw PII: silver's PII tables (and
  # dbt-athena's scratch copies of them) and lhs_gold_pii (and its _dev twin).
  statement {
    sid       = "DenyRawPiiCatalog"
    effect    = "Deny"
    actions   = ["glue:*"]
    resources = local.engine_pii_denied_tables
  }

  statement {
    sid       = "DenyRawPiiFiles"
    effect    = "Deny"
    actions   = ["s3:GetObject", "s3:GetObjectVersion"]
    resources = local.engine_pii_denied_objects
  }

  # Truth is the evaluation's answer key (D6), and Cortex is scored against it: denied outright,
  # as for lhs-agent, catalog and bucket, and the reconcile copies (ADR 0024).
  statement {
    sid     = "DenyTruthCatalog"
    effect  = "Deny"
    actions = ["glue:*"]
    resources = concat(
      [aws_glue_catalog_database.truth.arn, "${local.glue_table_arn}/${local.truth_db}/*"],
      [for db in aws_glue_catalog_database.truth_copies : db.arn],
      [for db in keys(local.truth_copies_dbs) : "${local.glue_table_arn}/${db}/*"],
    )
  }

  statement {
    sid       = "DenyTruthFiles"
    effect    = "Deny"
    actions   = ["s3:GetObject", "s3:GetObjectVersion", "s3:ListBucket"]
    resources = [aws_s3_bucket.zone["truth"].arn, "${aws_s3_bucket.zone["truth"].arn}/*"]
  }
}

resource "aws_iam_role_policy" "snowflake" {
  count = local.snowflake_enabled ? 1 : 0

  name   = "snowflake-read-gold"
  role   = aws_iam_role.snowflake[0].id
  policy = data.aws_iam_policy_document.snowflake.json
}

output "snowflake_role_arn" {
  description = "lhs-snowflake: Snowflake's catalog integration and external volume, read-only on masked lhs_gold (ADR 0047); null until snowflake_trust is set."
  value       = local.snowflake_enabled ? aws_iam_role.snowflake[0].arn : null
}
