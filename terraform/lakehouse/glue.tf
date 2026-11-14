# Bronze on Glue (docs/bronze-design.md; ADRs 0013, 0014): the Glue database, the job code in the
# ops bucket, the log groups and the jobs. Tables are created by the jobs, not by Terraform:
# Iceberg owns their metadata, and Terraform would fight every commit.

locals {
  repo           = "${path.module}/../.."
  bronze_db      = "lhs_bronze"
  warehouse      = "s3://${local.bucket_names["lakehouse"]}/warehouse"
  bronze_prefix  = "warehouse/${local.bronze_db}.db"
  jobs_prefix    = "jobs/bronze"
  bronze_log_dir = "/lhs/glue/bronze"

  # Iceberg catalog `lhs` backed by the Glue Data Catalog, data written with S3FileIO. Glue takes
  # several Spark settings in one --conf value, chained with " --conf ".
  bronze_spark_conf = join(" --conf ", [
    "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.catalog.lhs=org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.lhs.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog",
    "spark.sql.catalog.lhs.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
    "spark.sql.catalog.lhs.warehouse=${local.warehouse}",
    "spark.sql.session.timeZone=UTC",
  ])

  # Same code, different arguments, sizes and timeouts. G.1X is 4 vCPU and 16 GB per worker; two
  # workers (a driver and one executor) are the minimum.
  bronze_jobs = {
    day = {
      description = "Replace one landing day in every bronze table (pass --landing-date)"
      workers     = 2
      timeout     = 20
    }
    backfill = {
      description = "Replace every bronze table from all of landing"
      workers     = 4
      timeout     = 60
    }
    # Retention defaults (7 days of snapshots, orphans older than 3 days, compaction of days older
    # than 7) live in the code (D6); a run can override them with --snapshot-days etc.
    maintenance = {
      description = "Compact, rewrite manifests, expire snapshots and remove orphan files in every bronze table"
      workers     = 2
      timeout     = 30
    }
  }
}

resource "aws_glue_catalog_database" "bronze" {
  name         = local.bronze_db
  description  = "Bronze: landing rows as they arrived, one Iceberg table per landing table"
  location_uri = "s3://${local.bucket_names["lakehouse"]}/${local.bronze_prefix}"
}

# --- Job code (D7) ----------------------------------------------------------------------------
# Zipped here rather than built as a wheel, so `apply` from a fresh checkout needs no build step.

data "archive_file" "lhs_bronze" {
  type        = "zip"
  source_dir  = "${local.repo}/spark/src"
  output_path = "${path.module}/.build/lhs_bronze.zip"
  excludes    = ["**/__pycache__/**", "**/*.pyc", "**/.DS_Store"] # keep the zip, and plan, stable
}

resource "aws_s3_object" "bronze_code" {
  bucket = aws_s3_bucket.zone["ops"].id
  key    = "${local.jobs_prefix}/lhs_bronze.zip"
  source = data.archive_file.lhs_bronze.output_path
  etag   = data.archive_file.lhs_bronze.output_md5
}

resource "aws_s3_object" "bronze_entry" {
  bucket = aws_s3_bucket.zone["ops"].id
  key    = "${local.jobs_prefix}/bronze_entry.py"
  source = "${local.repo}/spark/glue/bronze_entry.py"
  etag   = filemd5("${local.repo}/spark/glue/bronze_entry.py")
}

# The simulator's spec is the contract (D5); one copy, so a spec change shows in the plan.
resource "aws_s3_object" "bronze_spec" {
  bucket = aws_s3_bucket.zone["ops"].id
  key    = "${local.jobs_prefix}/platforms.yml"
  source = "${local.repo}/simulator/config/platforms.yml"
  etag   = filemd5("${local.repo}/simulator/config/platforms.yml")
}

# --- Logs -------------------------------------------------------------------------------------
# Glue 5.0+ writes to <prefix>/error (system, Spark, Glue logger) and <prefix>/output (stdout and
# stderr) when --custom-logGroup-prefix is set. Owning both here gives them a retention and lets
# `destroy` remove them; Glue's default /aws-glue/jobs/* groups would outlive every teardown.

resource "aws_cloudwatch_log_group" "bronze" {
  for_each = toset(["error", "output"])

  name              = "${local.bronze_log_dir}/${each.key}"
  retention_in_days = 14
}

# --- Jobs -------------------------------------------------------------------------------------

resource "aws_glue_job" "bronze" {
  for_each = local.bronze_jobs

  name              = "lhs-bronze-${each.key}"
  description       = each.value.description
  role_arn          = aws_iam_role.bronze.arn
  glue_version      = "6.0"
  worker_type       = "G.1X"
  number_of_workers = each.value.workers
  timeout           = each.value.timeout
  max_retries       = 0

  # One run of each job at a time. This doesn't stop a day run and a backfill overlapping (two
  # jobs); the job code does: each overwrite is validated from the run's starting snapshot, so
  # the later commit fails instead of silently replacing the other's rows (ADR 0014, item 8).
  execution_property {
    max_concurrent_runs = 1
  }

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_object.bronze_entry.bucket}/${aws_s3_object.bronze_entry.key}"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"           = "python"
    "--datalake-formats"       = "iceberg"
    "--conf"                   = local.bronze_spark_conf
    "--extra-py-files"         = "s3://${aws_s3_object.bronze_code.bucket}/${aws_s3_object.bronze_code.key}"
    "--custom-logGroup-prefix" = local.bronze_log_dir
    "--job-bookmark-option"    = "job-bookmark-disable" # Glue's default, stated: ADR 0013
    "--run-mode"               = each.key
    "--landing"                = "s3://${local.bucket_names["landing"]}"
    "--spec"                   = "s3://${aws_s3_object.bronze_spec.bucket}/${aws_s3_object.bronze_spec.key}"
    "--platform"               = "expense_product"
    "--region"                 = var.region
  }

  depends_on = [aws_cloudwatch_log_group.bronze]
}
