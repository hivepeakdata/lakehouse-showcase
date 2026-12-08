# Query engines (docs/motherduck-design.md; ADRs 0026-0027): one read-only role per engine, all
# attaching the same read policy on silver, gold and the stream's tables. Engines find tables through the Glue
# Iceberg REST endpoint (glue.<region>.amazonaws.com/iceberg), which needs glue:GetCatalog plus
# the per-operation Glue actions, and read the files the metadata names with their own role's
# credentials (IAM only, so Glue vends none). Engines never write: no Glue write action, no S3
# write (ADR 0018). Nothing on truth, the truth copies, bronze, staging, landing, ops or _dev.
# lhs_stream (phase 2: transaction_events, spend_by_minute) was added in streaming slice 3, whose
# done-when is MotherDuck reading transaction_events.
# Snowflake and Databricks add their roles here, with their own trust and the same policy.

locals {
  # Database => its data prefix in the lakehouse bucket. Prod only: the "/" after the database
  # name in table ARNs and S3 prefixes keeps the _dev twins (lhs_silver_dev, ...) out. dbt puts
  # tables under warehouse/<db>/; Spark's Iceberg Glue catalog under warehouse/<db>.db/.
  engine_dbs = {
    lhs_silver = "warehouse/lhs_silver"
    lhs_gold   = "warehouse/lhs_gold"
    lhs_stream = local.stream_prefix
  }
}

data "aws_iam_policy_document" "engine_read" {
  statement {
    sid     = "ReadCatalog"
    effect  = "Allow"
    actions = ["glue:GetCatalog", "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables"]
    resources = concat(
      [local.glue_catalog_arn],
      [for db, _ in local.engine_dbs : "${local.glue_db_arn}/${db}"],
      [for db, _ in local.engine_dbs : "${local.glue_table_arn}/${db}/*"],
    )
  }

  # No s3:ListBucket: Iceberg readers open the files the manifests name. Added, prefix-
  # conditioned, only if slice 1 finds DuckDB needs it.
  statement {
    sid       = "ReadTableFiles"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = [for _, prefix in local.engine_dbs : "${aws_s3_bucket.zone["lakehouse"].arn}/${prefix}/*"]
  }

  # Phase 3 slice 3 (ADR 0038): engines read people through gold, masked. An explicit Deny on
  # every silver table with a column the spec classes direct or sensitive (current and
  # versions), and on lhs_gold_pii (and its _dev twin), so no later Allow can open them. The
  # denies cover dbt-athena's scratch tables too: `<t>__ha` and `<t>__bkp` while a table is
  # replaced, `<t>_versions__dbt_tmp` (its own S3 prefix, the day's new rows) during a merge
  # (slice 3 review, from CloudTrail). `__` keeps the pattern off any other table's name.
  statement {
    sid       = "DenyRawPiiCatalog"
    effect    = "Deny"
    actions   = ["glue:*"]
    resources = local.engine_pii_denied_tables
  }

  statement {
    sid       = "DenyRawPiiFiles"
    effect    = "Deny"
    actions   = ["s3:GetObject"]
    resources = local.engine_pii_denied_objects
  }
}

locals {
  engine_pii_silver_tables = flatten([for t, _ in local.pii_tables : [t, "${t}_versions"]])
  engine_pii_denied_tables = concat(
    flatten([for t in local.engine_pii_silver_tables : [
      "${local.glue_table_arn}/lhs_silver/${t}",
      "${local.glue_table_arn}/lhs_silver/${t}__*",
    ]]),
    ["${local.glue_db_arn}/${local.pii_db}*", "${local.glue_table_arn}/${local.pii_db}*/*"],
  )
  engine_pii_denied_objects = concat(
    flatten([for t in local.engine_pii_silver_tables : [
      "${aws_s3_bucket.zone["lakehouse"].arn}/warehouse/lhs_silver/${t}/*",
      "${aws_s3_bucket.zone["lakehouse"].arn}/warehouse/lhs_silver/${t}__*",
    ]]),
    ["${aws_s3_bucket.zone["lakehouse"].arn}/${local.pii_prefix}*"],
  )
}

# --- lhs-motherduck (ADR 0027) ------------------------------------------------------------------
# MotherDuck can't assume a role, so the owner's SSO admin session assumes this one (CLI profile
# lhs-motherduck) and a MotherDuck secret stores the resulting session credentials, which expire
# within an hour (role chaining). Plain DuckDB on the laptop uses the same profile.

resource "aws_iam_role" "motherduck" {
  name               = "lhs-motherduck"
  description        = "MotherDuck and DuckDB: read silver and gold through the Glue Iceberg REST catalog (ADRs 0026-0027)"
  assume_role_policy = data.aws_iam_policy_document.sso_admin_trust.json
}

resource "aws_iam_role_policy" "motherduck" {
  name   = "engine-read"
  role   = aws_iam_role.motherduck.id
  policy = data.aws_iam_policy_document.engine_read.json
}
