# Workload roles (ADR 0009, item 4). Later phases add engine roles here.

# Who may assume the roles people run from the CLI (lhs-simulator-writer, lhs-dbt,
# lhs-reconcile): the account's Identity Center administrator role. SSO role names carry a
# generated suffix, so the trust matches the principal ARN by pattern instead of naming the role.
data "aws_iam_policy_document" "sso_admin_trust" {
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

# The same roles are the ECS task roles of the pipeline steps (ADR 0022, decision 2): a second
# statement trusts ecs-tasks.amazonaws.com for this account's tasks (confused-deputy guard; ECS
# doesn't support a specific cluster in aws:SourceArn, so the ARN is the account's ECS
# resources). The Identity Center statement stays, so the CLI profiles keep working.
data "aws_iam_policy_document" "step_role_trust" {
  source_policy_documents = [data.aws_iam_policy_document.sso_admin_trust.json]

  statement {
    sid     = "EcsTasks"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [var.showcase_account_id]
    }

    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values   = ["arn:aws:ecs:${var.region}:${var.showcase_account_id}:*"]
    }
  }
}

# --- lhs-simulator-writer (ADR 0011) --------------------------------------------------------
# Used by scripts/sim_run.sh, locally through the lhs-simulator CLI profile and later by Airflow,
# so the permissions are exercised before the scheduler exists.

resource "aws_iam_role" "simulator_writer" {
  name               = "lhs-simulator-writer"
  description        = "Uploads simulator output to landing, truth and ops/state (ADR 0011)"
  assume_role_policy = data.aws_iam_policy_document.step_role_trust.json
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

# ADR 0025: register the truth tables' partitions after each upload (scripts/truth_partitions.py).
# Create only: no update or delete, and nothing outside lhs_truth's tables.
data "aws_iam_policy_document" "simulator_writer_partitions" {
  statement {
    sid     = "RegisterTruthPartitions"
    effect  = "Allow"
    actions = ["glue:GetTable", "glue:BatchCreatePartition"]
    resources = [
      local.glue_catalog_arn,
      aws_glue_catalog_database.truth.arn,
      "${local.glue_table_arn}/${local.truth_db}/*",
    ]
  }
}

resource "aws_iam_role_policy" "simulator_writer" {
  name   = "simulator-writer"
  role   = aws_iam_role.simulator_writer.id
  policy = data.aws_iam_policy_document.simulator_writer.json
}

resource "aws_iam_role_policy" "simulator_writer_partitions" {
  name   = "simulator-writer-partitions"
  role   = aws_iam_role.simulator_writer.id
  policy = data.aws_iam_policy_document.simulator_writer_partitions.json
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

# --- Shared by lhs-dbt and lhs-reconcile (silver design D7) -------------------------------------
# Athena runs queries with the caller's credentials, so each role needs the S3 and Glue
# permissions of what it queries, plus its own workgroup and results prefix.

locals {
  glue_catalog_arn = "arn:aws:glue:${var.region}:${var.showcase_account_id}:catalog"
  glue_db_arn      = "arn:aws:glue:${var.region}:${var.showcase_account_id}:database"
  glue_table_arn   = "arn:aws:glue:${var.region}:${var.showcase_account_id}:table"
  athena_catalog   = "arn:aws:athena:${var.region}:${var.showcase_account_id}:datacatalog/AwsDataCatalog"

  # Running queries in one workgroup (Athena docs, "running queries in a specified workgroup").
  athena_query_actions = [
    "athena:GetWorkGroup",
    "athena:StartQueryExecution",
    "athena:StopQueryExecution",
    "athena:GetQueryExecution",
    "athena:BatchGetQueryExecution",
    "athena:ListQueryExecutions",
    "athena:GetQueryResults",
    "athena:GetQueryResultsStream",
  ]

  # Catalog metadata through Athena's API (dbt-athena reads the catalog this way too).
  athena_catalog_actions = [
    "athena:GetDataCatalog",
    "athena:ListDatabases",
    "athena:GetDatabase",
    "athena:ListTableMetadata",
    "athena:GetTableMetadata",
  ]

  # Reading a table's definition. GetPartitions: Athena asks for it on CREATE TABLE and on
  # Hive-style tables; Iceberg and partition-projected tables have no Glue partitions.
  glue_read_actions = ["glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:GetPartitions"]

  # Workgroup results: Athena writes the result files and reads them back for GetQueryResults.
  athena_results_object_actions = [
    "s3:GetObject",
    "s3:PutObject",
    "s3:AbortMultipartUpload",
    "s3:ListMultipartUploadParts",
  ]

  dbt_db_arns = [for db in aws_glue_catalog_database.dbt : db.arn]
  dbt_table_arns = [
    for db in keys(local.dbt_databases) : "${local.glue_table_arn}/${db}/*"
  ]

  # Silver and gold databases (no staging), prod and dev: what reconciliation may read.
  reconcile_dbs = [for db in keys(local.dbt_databases) : db if !startswith(db, "lhs_staging")]
}

# --- lhs-dbt (silver design D7) ----------------------------------------------------------------
# The pipeline role: dbt build, run and maintain, locally through the lhs-dbt CLI profile and
# later from Airflow. Reads bronze, writes staging, silver and gold. Nothing on truth (ADR 0010,
# ADR 0017) and no write on bronze.

resource "aws_iam_role" "dbt" {
  name               = "lhs-dbt"
  description        = "dbt on Athena: bronze to staging, silver and gold (ADRs 0015-0016)"
  assume_role_policy = data.aws_iam_policy_document.step_role_trust.json
}

data "aws_iam_policy_document" "dbt" {
  statement {
    sid       = "RunQueriesInOwnWorkgroup"
    effect    = "Allow"
    actions   = local.athena_query_actions
    resources = [aws_athena_workgroup.lhs["dbt"].arn]
  }

  statement {
    sid       = "ReadCatalogThroughAthena"
    effect    = "Allow"
    actions   = local.athena_catalog_actions
    resources = [local.athena_catalog]
  }

  # Listing database names (dbt checks its schemas exist). Names only: tables are per database.
  statement {
    sid       = "ListDatabases"
    effect    = "Allow"
    actions   = ["glue:GetDatabases"]
    resources = [local.glue_catalog_arn, "${local.glue_db_arn}/*"]
  }

  statement {
    sid     = "ReadBronzeCatalog"
    effect  = "Allow"
    actions = local.glue_read_actions
    resources = [
      local.glue_catalog_arn,
      aws_glue_catalog_database.bronze.arn,
      "${local.glue_table_arn}/${local.bronze_db}/*",
    ]
  }

  # Create, commit and drop tables and views in its own databases. dbt-athena replaces a table
  # by building a temporary one and swapping it in through the Glue API (UpdateTable,
  # DeleteTable), and expires the old Glue table versions it leaves (versions_to_keep). No
  # CreateDatabase or DeleteDatabase: the databases are Terraform's.
  statement {
    sid    = "WriteDbtCatalog"
    effect = "Allow"
    actions = concat(local.glue_read_actions, [
      "glue:CreateTable",
      "glue:UpdateTable",
      "glue:DeleteTable",
      "glue:GetTableVersion",
      "glue:GetTableVersions",
      "glue:DeleteTableVersion",
      "glue:BatchDeleteTableVersion",
    ])
    resources = concat([local.glue_catalog_arn], local.dbt_db_arns, local.dbt_table_arns)
  }

  # Athena looks up the region of every bucket a query touches.
  statement {
    sid       = "BucketLocations"
    effect    = "Allow"
    actions   = ["s3:GetBucketLocation"]
    resources = [aws_s3_bucket.zone["lakehouse"].arn, aws_s3_bucket.zone["ops"].arn]
  }

  statement {
    sid       = "ListWarehouse"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.zone["lakehouse"].arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values = concat(
        [local.bronze_prefix, "${local.bronze_prefix}/*"],
        [for p in local.dbt_write_prefixes : "${p}*"],
      )
    }
  }

  statement {
    sid       = "ReadBronzeData"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.zone["lakehouse"].arn}/${local.bronze_prefix}/*"]
  }

  # Athena lists in-progress multipart uploads in every bucket it writes to (AWS knowledge center,
  # "Athena output location errors"). Kept apart from the prefix-conditioned ListBucket
  # statements: it returns upload keys only, never object data.
  statement {
    sid       = "ListMultipartUploads"
    effect    = "Allow"
    actions   = ["s3:ListBucketMultipartUploads"]
    resources = [aws_s3_bucket.zone["lakehouse"].arn, aws_s3_bucket.zone["ops"].arn]
  }

  # Delete: merges, table swaps and VACUUM (snapshot expiry, orphan removal; ADR 0018).
  statement {
    sid    = "ReadWriteSilverGoldData"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:AbortMultipartUpload",
      "s3:ListMultipartUploadParts",
    ]
    resources = [for p in local.dbt_write_prefixes : "${aws_s3_bucket.zone["lakehouse"].arn}/${p}*"]
  }

  statement {
    sid       = "ListOwnAthenaResults"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.zone["ops"].arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["${local.athena_results_prefix}/dbt", "${local.athena_results_prefix}/dbt/*"]
    }
  }

  statement {
    sid       = "ReadWriteOwnAthenaResults"
    effect    = "Allow"
    actions   = local.athena_results_object_actions
    resources = ["${aws_s3_bucket.zone["ops"].arn}/${local.athena_results_prefix}/dbt/*"]
  }

  # dbt_run.sh uploads run_results.json and manifest.json after every run (D9). Write only: the
  # artifacts are for people and Airflow to read, not for the pipeline.
  statement {
    sid       = "WriteDbtArtifacts"
    effect    = "Allow"
    actions   = ["s3:PutObject"]
    resources = ["${aws_s3_bucket.zone["ops"].arn}/${local.dbt_artifacts_prefix}/*"]
  }

  # Phase 3 slice 3 (pii.tf): dbt-athena tags lhs_gold_pii's columns after each build. IAM lets
  # it call Lake Formation's tag API; Lake Formation's own grant (ASSOCIATE on the pii tag)
  # decides which tags it may attach. The catalog is the only resource these actions take.
  statement {
    sid    = "TagPiiColumns"
    effect = "Allow"
    actions = [
      "lakeformation:GetResourceLFTags",
      "lakeformation:AddLFTagsToResource",
      "lakeformation:RemoveLFTagsFromResource",
    ]
    resources = ["arn:aws:lakeformation:${var.region}:${var.showcase_account_id}:catalog:${var.showcase_account_id}"]
  }
}

resource "aws_iam_role_policy" "dbt" {
  name   = "dbt"
  role   = aws_iam_role.dbt.id
  policy = data.aws_iam_policy_document.dbt.json
}

# --- lhs-reconcile (ADR 0017) ------------------------------------------------------------------
# Test-only: reads truth, silver and gold. Writes only its own Athena results, which since ADR 0024
# include its copies of the truth tables (one per reconcile), never silver, gold or truth itself.
# Never used by a pipeline step.

resource "aws_iam_role" "reconcile" {
  name               = "lhs-reconcile"
  description        = "Reconciliation tests: read truth, silver and gold; write only truth copies (ADR 0017, 0024)"
  assume_role_policy = data.aws_iam_policy_document.step_role_trust.json
}

data "aws_iam_policy_document" "reconcile" {
  statement {
    sid       = "RunQueriesInOwnWorkgroup"
    effect    = "Allow"
    actions   = local.athena_query_actions
    resources = [aws_athena_workgroup.lhs["reconcile"].arn]
  }

  statement {
    sid       = "ReadCatalogThroughAthena"
    effect    = "Allow"
    actions   = local.athena_catalog_actions
    resources = [local.athena_catalog]
  }

  statement {
    sid       = "ListDatabases"
    effect    = "Allow"
    actions   = ["glue:GetDatabases"]
    resources = [local.glue_catalog_arn, "${local.glue_db_arn}/*"]
  }

  # Table definitions only; no create, update or delete anywhere.
  statement {
    sid     = "ReadTruthSilverGoldCatalog"
    effect  = "Allow"
    actions = local.glue_read_actions
    resources = concat(
      [local.glue_catalog_arn, aws_glue_catalog_database.truth.arn],
      ["${local.glue_table_arn}/${local.truth_db}/*"],
      [for db in local.reconcile_dbs : aws_glue_catalog_database.dbt[db].arn],
      [for db in local.reconcile_dbs : "${local.glue_table_arn}/${db}/*"],
    )
  }

  # The truth copies (ADR 0024): dbt-athena drops and recreates each one every run.
  statement {
    sid    = "ManageTruthCopiesCatalog"
    effect = "Allow"
    actions = concat(local.glue_read_actions, [
      "glue:CreateTable",
      "glue:UpdateTable",
      "glue:DeleteTable",
    ])
    resources = concat(
      [local.glue_catalog_arn],
      [for db in aws_glue_catalog_database.truth_copies : db.arn],
      [for db in keys(local.truth_copies_dbs) : "${local.glue_table_arn}/${db}/*"],
    )
  }

  # Athena writes the copies' files under the workgroup's results (tables/), which the results
  # statements below already cover; dbt-athena deletes them itself when it drops a Hive table.
  statement {
    sid       = "DeleteTruthCopies"
    effect    = "Allow"
    actions   = ["s3:DeleteObject"]
    resources = ["${aws_s3_bucket.zone["ops"].arn}/${local.athena_results_prefix}/reconcile/tables/*"]
  }

  statement {
    sid     = "BucketLocations"
    effect  = "Allow"
    actions = ["s3:GetBucketLocation"]
    resources = [
      aws_s3_bucket.zone["truth"].arn,
      aws_s3_bucket.zone["lakehouse"].arn,
      aws_s3_bucket.zone["ops"].arn,
    ]
  }

  # Athena lists in-progress multipart uploads where it writes: here only the results bucket.
  statement {
    sid       = "ListMultipartUploads"
    effect    = "Allow"
    actions   = ["s3:ListBucketMultipartUploads"]
    resources = [aws_s3_bucket.zone["ops"].arn]
  }

  # Truth is read whole, as the simulator writer writes it whole: it holds nothing else.
  statement {
    sid       = "ListTruth"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.zone["truth"].arn]
  }

  statement {
    sid       = "ReadTruth"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.zone["truth"].arn}/*"]
  }

  statement {
    sid       = "ListSilverGold"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.zone["lakehouse"].arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = [for p in local.dbt_write_prefixes : "${p}*"]
    }
  }

  statement {
    sid       = "ReadSilverGold"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = [for p in local.dbt_write_prefixes : "${aws_s3_bucket.zone["lakehouse"].arn}/${p}*"]
  }

  statement {
    sid       = "ListOwnAthenaResults"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.zone["ops"].arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values = [
        "${local.athena_results_prefix}/reconcile",
        "${local.athena_results_prefix}/reconcile/*",
      ]
    }
  }

  statement {
    sid       = "ReadWriteOwnAthenaResults"
    effect    = "Allow"
    actions   = local.athena_results_object_actions
    resources = ["${aws_s3_bucket.zone["ops"].arn}/${local.athena_results_prefix}/reconcile/*"]
  }

  # dbt_run.sh reconcile uploads its run_results.json and manifest.json (D9), beside the
  # pipeline's: write only, no read or delete, and nothing in the lakehouse or truth buckets.
  statement {
    sid       = "WriteDbtArtifacts"
    effect    = "Allow"
    actions   = ["s3:PutObject"]
    resources = ["${aws_s3_bucket.zone["ops"].arn}/${local.dbt_artifacts_prefix}/*"]
  }
}

resource "aws_iam_role_policy" "reconcile" {
  name   = "reconcile"
  role   = aws_iam_role.reconcile.id
  policy = data.aws_iam_policy_document.reconcile.json
}
