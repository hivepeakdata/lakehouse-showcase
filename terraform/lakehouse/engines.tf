# Query engines (docs/motherduck-design.md; ADRs 0026-0027): one read-only role per engine, all
# attaching the same read policy on silver and gold. Engines find tables through the Glue
# Iceberg REST endpoint (glue.<region>.amazonaws.com/iceberg), which needs glue:GetCatalog plus
# the per-operation Glue actions, and read the files the metadata names with their own role's
# credentials (IAM only, so Glue vends none). Engines never write: no Glue write action, no S3
# write (ADR 0018). Nothing on truth, the truth copies, bronze, staging, landing, ops or _dev.
# Snowflake and Databricks add their roles here, with their own trust and the same policy.

locals {
  # Silver and gold only, prod only. The "/" after the database name in table ARNs and S3
  # prefixes keeps the _dev twins (lhs_silver_dev, ...) out.
  engine_dbs = ["lhs_silver", "lhs_gold"]
}

data "aws_iam_policy_document" "engine_read" {
  statement {
    sid     = "ReadCatalog"
    effect  = "Allow"
    actions = ["glue:GetCatalog", "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables"]
    resources = concat(
      [local.glue_catalog_arn],
      [for db in local.engine_dbs : "${local.glue_db_arn}/${db}"],
      [for db in local.engine_dbs : "${local.glue_table_arn}/${db}/*"],
    )
  }

  # No s3:ListBucket: Iceberg readers open the files the manifests name. Added, prefix-
  # conditioned, only if slice 1 finds DuckDB needs it.
  statement {
    sid       = "ReadTableFiles"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = [for db in local.engine_dbs : "${aws_s3_bucket.zone["lakehouse"].arn}/warehouse/${db}/*"]
  }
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
