# PII governance (phase 3 slice 3; docs/phase3-design.md D5, D6; ADRs 0038, 0039).
#
# - lhs_gold masks the columns the spec classes direct or sensitive; the raw values are only in
#   lhs_gold_pii, a dbt database like the others (silver_gold.tf), whose tables dbt builds.
# - IAM decides which tables a role can open. lhs-motherduck (and every engine role after it) is
#   explicitly denied the silver tables with restricted columns and lhs_gold_pii (engines.tf).
# - Lake Formation runs in hybrid mode on lhs_gold_pii's prefix only. lhs-pii-reader and
#   lhs-finance are opted in there and read through Athena by LF-Tag: pii=direct for both,
#   pii=sensitive for lhs-finance only. Every other role (lhs-dbt, lhs-reconcile) isn't opted in
#   and keeps IAM. No IAM_ALLOWED_PRINCIPALS grant is revoked anywhere.
#
# The account's Lake Formation settings (who is a data lake administrator, the "IAM only"
# defaults for new databases and tables) are not managed here: the provider's delete of
# aws_lakeformation_data_lake_settings clears the IAM_ALLOWED_PRINCIPALS defaults, so a destroy
# would leave the next apply's databases governed by Lake Formation for every role. The owner
# adds the Identity Center admin role as a data lake administrator once
# (docs/runbooks/aws-account-setup.md); it persists across destroys, like the account itself.

locals {
  # ADR 0038: direct and sensitive columns are masked in gold and kept raw in lhs_gold_pii; quasi
  # columns stay as they are. The LF-Tag's values are the restricted classes the spec uses.
  pii_restricted = ["direct", "sensitive"]
  pii_tables = {
    for t in local.spec.platforms[local.spec_platform].tables : t.name => sort(distinct([
      for c in t.columns : c.pii if contains(local.pii_restricted, try(c.pii, ""))
    ]))
    if anytrue([for c in t.columns : contains(local.pii_restricted, try(c.pii, ""))])
  }
  pii_tag_values = sort(distinct(flatten(values(local.pii_tables))))

  pii_db     = "lhs_gold_pii"
  pii_prefix = "warehouse/${local.pii_db}" # dbt: warehouse/lhs_gold_pii/<table>/<uuid>/

  # Who reads lhs_gold_pii through Lake Formation, and which classes each may see (D6). A
  # lookup's key column carries pii=direct (dbt/scripts/gen_gold_pii.py, KEY_TAG), so both
  # roles can open both lookups; lhs-pii-reader then sees no tax_id column.
  pii_readers = {
    pii-reader = {
      description = "Raw names and emails in lhs_gold_pii through Athena, by LF-Tag pii=direct (ADR 0039)"
      classes     = ["direct"]
    }
    finance = {
      description = "Raw names, emails and EINs in lhs_gold_pii through Athena, by LF-Tags pii=direct and pii=sensitive (ADR 0039)"
      classes     = local.pii_tag_values
    }
  }
}

# --- The registered location (hybrid mode) ----------------------------------------------------
# A role of our own rather than the service-linked role: it is destroyed with the stack, and a
# location registered with the service-linked role can't be switched to hybrid mode later.

data "aws_iam_policy_document" "lakeformation_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["lakeformation.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [var.showcase_account_id]
    }
  }
}

resource "aws_iam_role" "lakeformation_pii" {
  name               = "lhs-lakeformation-pii"
  description        = "Lake Formation's data access to lhs_gold_pii's prefix, vended to opted-in readers (ADR 0039)"
  assume_role_policy = data.aws_iam_policy_document.lakeformation_trust.json
}

data "aws_iam_policy_document" "lakeformation_pii" {
  statement {
    sid       = "ListPiiPrefix"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.zone["lakehouse"].arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = [local.pii_prefix, "${local.pii_prefix}/*"]
    }
  }

  statement {
    sid       = "ReadWritePiiPrefix"
    effect    = "Allow"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.zone["lakehouse"].arn}/${local.pii_prefix}/*"]
  }
}

resource "aws_iam_role_policy" "lakeformation_pii" {
  name   = "pii-prefix"
  role   = aws_iam_role.lakeformation_pii.id
  policy = data.aws_iam_policy_document.lakeformation_pii.json
}

resource "aws_lakeformation_resource" "pii" {
  arn                   = "${aws_s3_bucket.zone["lakehouse"].arn}/${local.pii_prefix}"
  role_arn              = aws_iam_role.lakeformation_pii.arn
  hybrid_access_enabled = true

  depends_on = [aws_iam_role_policy.lakeformation_pii]
}

# --- LF-Tags from the spec ---------------------------------------------------------------------
# The tag exists here; dbt attaches it to lhs_gold_pii's columns after every build (the tables
# are dbt's, and a rebuild swaps in a new Glue table).

resource "aws_lakeformation_lf_tag" "pii" {
  key    = "pii"
  values = local.pii_tag_values
}

# lhs-dbt tags the columns of the tables it creates (ASSOCIATE; DESCRIBE to read the tags back).
resource "aws_lakeformation_permissions" "dbt_pii_tag" {
  principal   = aws_iam_role.dbt.arn
  permissions = ["ASSOCIATE", "DESCRIBE"]

  lf_tag {
    key    = aws_lakeformation_lf_tag.pii.key
    values = aws_lakeformation_lf_tag.pii.values
  }
}

# Creating a table in a registered location takes the data location permission, hybrid mode or
# not; lhs-dbt still reads and writes the files with its own IAM credentials (not opted in).
resource "aws_lakeformation_permissions" "dbt_pii_location" {
  principal   = aws_iam_role.dbt.arn
  permissions = ["DATA_LOCATION_ACCESS"]

  data_location {
    arn = aws_lakeformation_resource.pii.arn
  }
}

# --- lhs-pii-reader and lhs-finance ------------------------------------------------------------
# Assumed from the owner's Identity Center admin session, like lhs-dbt. IAM lets them run
# Athena in their own workgroup and read lhs_gold_pii's definitions; it gives them no S3 access
# to the warehouse: Lake Formation vends credentials for the registered prefix, scoped to what
# their grants allow.

resource "aws_iam_role" "pii_reader" {
  for_each = local.pii_readers

  name               = "lhs-${each.key}"
  description        = each.value.description
  assume_role_policy = data.aws_iam_policy_document.sso_admin_trust.json
}

data "aws_iam_policy_document" "pii_reader" {
  for_each = local.pii_readers

  statement {
    sid       = "RunQueriesInOwnWorkgroup"
    effect    = "Allow"
    actions   = local.athena_query_actions
    resources = [aws_athena_workgroup.lhs[each.key].arn]
  }

  statement {
    sid       = "ReadCatalogThroughAthena"
    effect    = "Allow"
    actions   = local.athena_catalog_actions
    resources = [local.athena_catalog]
  }

  statement {
    sid       = "ReadPiiCatalog"
    effect    = "Allow"
    actions   = concat(local.glue_read_actions, ["glue:GetDatabases"])
    resources = [local.glue_catalog_arn, "${local.glue_db_arn}/${local.pii_db}", "${local.glue_table_arn}/${local.pii_db}/*"]
  }

  # Lake Formation's credential vending. The action has no resource-level permissions (it isn't
  # a data action: what it vends is decided by the role's Lake Formation grants).
  statement {
    sid       = "LakeFormationDataAccess"
    effect    = "Allow"
    actions   = ["lakeformation:GetDataAccess"]
    resources = ["*"]
  }

  statement {
    sid       = "BucketLocations"
    effect    = "Allow"
    actions   = ["s3:GetBucketLocation", "s3:ListBucketMultipartUploads"]
    resources = [aws_s3_bucket.zone["ops"].arn]
  }

  statement {
    sid       = "ListOwnAthenaResults"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.zone["ops"].arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["${local.athena_results_prefix}/${each.key}", "${local.athena_results_prefix}/${each.key}/*"]
    }
  }

  statement {
    sid       = "ReadWriteOwnAthenaResults"
    effect    = "Allow"
    actions   = local.athena_results_object_actions
    resources = ["${aws_s3_bucket.zone["ops"].arn}/${local.athena_results_prefix}/${each.key}/*"]
  }
}

resource "aws_iam_role_policy" "pii_reader" {
  for_each = local.pii_readers

  name   = "pii-read"
  role   = aws_iam_role.pii_reader[each.key].id
  policy = data.aws_iam_policy_document.pii_reader[each.key].json
}

# Lake Formation grants: see the database, and SELECT the columns whose tag each role may read.
resource "aws_lakeformation_permissions" "pii_reader_database" {
  for_each = local.pii_readers

  principal   = aws_iam_role.pii_reader[each.key].arn
  permissions = ["DESCRIBE"]

  database {
    name = aws_glue_catalog_database.dbt[local.pii_db].name
  }

  # The provider (6.73) reads the database's IAM_ALLOWED_PRINCIPALS grant (ALL) into this
  # resource's permissions and plans a replacement on every run; list-permissions shows each
  # role holds DESCRIBE only (slice 3, 2026-12-08).
  lifecycle {
    ignore_changes = [permissions]
  }
}

resource "aws_lakeformation_permissions" "pii_reader_tables" {
  for_each = local.pii_readers

  principal   = aws_iam_role.pii_reader[each.key].arn
  permissions = ["SELECT", "DESCRIBE"]

  lf_tag_policy {
    resource_type = "TABLE"

    expression {
      key    = aws_lakeformation_lf_tag.pii.key
      values = each.value.classes
    }
  }
}

# Opt-in: Lake Formation, not IAM, decides what these two roles see in lhs_gold_pii (hybrid
# mode). The table wildcard covers tables dbt creates later (checked in slice 3: a rebuilt
# lookup is read by both roles as before). One opt-in at a time: created in parallel, Lake
# Formation refused some with "EntityNotFoundException: Database lhs_gold_pii not found" while
# an identical request beside them succeeded (slice 3, 2026-12-08), so each waits for the last.
# catalog_id is stated: the API returns it, and the provider (6.73) replaces an opt-in whose
# config leaves it unset.

resource "aws_lakeformation_opt_in" "finance_database" {
  principal {
    data_lake_principal_identifier = aws_iam_role.pii_reader["finance"].arn
  }

  resource_data {
    database {
      catalog_id = var.showcase_account_id
      name       = aws_glue_catalog_database.dbt[local.pii_db].name
    }
  }

  depends_on = [aws_lakeformation_resource.pii, aws_lakeformation_permissions.pii_reader_tables]
}

resource "aws_lakeformation_opt_in" "finance_tables" {
  principal {
    data_lake_principal_identifier = aws_iam_role.pii_reader["finance"].arn
  }

  resource_data {
    table {
      catalog_id    = var.showcase_account_id
      database_name = aws_glue_catalog_database.dbt[local.pii_db].name
      wildcard      = true
    }
  }

  depends_on = [aws_lakeformation_opt_in.finance_database]
}

resource "aws_lakeformation_opt_in" "pii_reader_database" {
  principal {
    data_lake_principal_identifier = aws_iam_role.pii_reader["pii-reader"].arn
  }

  resource_data {
    database {
      catalog_id = var.showcase_account_id
      name       = aws_glue_catalog_database.dbt[local.pii_db].name
    }
  }

  depends_on = [aws_lakeformation_opt_in.finance_tables]
}

resource "aws_lakeformation_opt_in" "pii_reader_tables" {
  principal {
    data_lake_principal_identifier = aws_iam_role.pii_reader["pii-reader"].arn
  }

  resource_data {
    table {
      catalog_id    = var.showcase_account_id
      database_name = aws_glue_catalog_database.dbt[local.pii_db].name
      wildcard      = true
    }
  }

  depends_on = [aws_lakeformation_opt_in.pii_reader_database]
}

moved {
  from = aws_lakeformation_opt_in.pii_reader_database["finance"]
  to   = aws_lakeformation_opt_in.finance_database
}

moved {
  from = aws_lakeformation_opt_in.pii_reader_tables["finance"]
  to   = aws_lakeformation_opt_in.finance_tables
}

moved {
  from = aws_lakeformation_opt_in.pii_reader_database["pii-reader"]
  to   = aws_lakeformation_opt_in.pii_reader_database
}

moved {
  from = aws_lakeformation_opt_in.pii_reader_tables["pii-reader"]
  to   = aws_lakeformation_opt_in.pii_reader_tables
}
