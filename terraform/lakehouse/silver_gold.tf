# Silver and gold (docs/silver-gold-design.md; ADRs 0015-0018): the Glue databases dbt writes to,
# the truth tables reconciliation reads, and an Athena workgroup per role. Silver, gold and
# staging tables are created by dbt, never by Terraform (as bronze's are by the jobs); `destroy`
# drops them with their databases.

locals {
  # Pipeline databases (D7), each with a _dev twin for the dbt `dev` target, so a half-finished
  # model never replaces a demo table. Staging holds Athena views only, which the query engines
  # can't read, so it is kept apart from the databases they will be given.
  dbt_layers = {
    lhs_staging = "Staging: dbt views over bronze (cast, trim, coalesce the merchant column)"
    lhs_silver  = "Silver: deduplicated row versions and current rows, Iceberg tables built by dbt"
    lhs_gold    = "Gold: dimensions, facts and marts, Iceberg tables built by dbt"
    # Phase 3 slice 3 (ADR 0038): the raw values of gold's masked columns, for named roles only.
    lhs_gold_pii = "Gold PII: raw values of the columns lhs_gold masks, Iceberg tables built by dbt (ADR 0038)"
  }
  dbt_databases = merge(
    local.dbt_layers,
    { for db, d in local.dbt_layers : "${db}_dev" => "${d} (dev target)" },
  )

  # Silver and gold data sits under warehouse/<database>... beside bronze. The prefix pattern
  # covers both `lhs_silver.db/` and dbt-athena's `<s3_data_dir>/<schema>/` naming (settled in
  # slice 2) and the _dev twins, and warehouse/lhs_gold* covers lhs_gold_pii (ADR 0038) too.
  # Staging has no data (views), so it gets no S3 prefix.
  dbt_write_prefixes = ["warehouse/lhs_silver", "warehouse/lhs_gold"]

  # --- Truth (ADR 0017) -----------------------------------------------------------------------
  # One external parquet table per truth table, schema from the spec, as bronze's (bronze D5).
  # Truth files carry the spec's data columns (always `merchant_name`: the rename is landing
  # corruption) and the metadata columns; `dt` is the folder, not a column in the files.
  spec          = yamldecode(file("${local.repo}/simulator/config/platforms.yml"))
  spec_platform = "expense_product"
  truth_db      = "lhs_truth"
  truth_root    = "s3://${local.bucket_names["truth"]}/${local.spec_platform}"

  # Spec data_type -> Hive type, as the simulator writes them (simulator/src/expense_sim/emit.py):
  # uuid as a string, integer as int64, timestamp_utc as a UTC microsecond timestamp.
  # An unknown type fails the plan (missing map key); decimal(p,s) passes through.
  hive_types = {
    uuid          = "string"
    string        = "string"
    integer       = "bigint"
    boolean       = "boolean"
    date          = "date"
    timestamp_utc = "timestamp"
  }

  truth_tables = {
    for t in local.spec.platforms[local.spec_platform].tables : t.name => [
      for c in concat(t.columns, local.spec.output.metadata_columns) : {
        name = c.name
        type = (
          startswith(c.data_type, "decimal(")
          ? replace(c.data_type, " ", "")
          : local.hive_types[c.data_type]
        )
      }
    ]
  }

  # Athena workgroups, one per role (D7). Results are enforced under ops/athena/<name>/, so a
  # client can't write them elsewhere and neither role can read the other's results.
  workgroups = {
    dbt       = "dbt pipeline runs (lhs-dbt): staging, silver, gold, maintenance"
    reconcile = "Reconciliation against truth (lhs-reconcile), read-only on every table"
    # Phase 3 slice 3 (pii.tf): the two roles that read lhs_gold_pii through Lake Formation.
    pii-reader = "Raw names and emails in lhs_gold_pii (lhs-pii-reader, ADR 0039)"
    finance    = "Raw names, emails and EINs in lhs_gold_pii (lhs-finance, ADR 0039)"
    # Phase 4 slice 3 (agent.tf): the agent's run_query, read-only on masked lhs_gold.
    agent = "The agent's queries (lhs-agent): read-only on masked lhs_gold (ADR 0045)"
  }
  athena_results_prefix = "athena"
  dbt_artifacts_prefix  = "dbt" # dbt_run.sh: <date>/<run id>/run_results.json, manifest.json

  # Cost guard per query (D7): 1 GiB is about four times all of bronze at scale 0.1 (~265 MB),
  # so a full refresh fits and a runaway query stops at about half a cent. Raise for scale 1.
  athena_bytes_cutoff = 1024 * 1024 * 1024

  # Per-workgroup overrides. The agent's (phase 4 D5), set in slice 3 from gold measured as
  # lhs-agent on 2026-12-08 (`agent proof --measure`, every column of each table read once):
  # fct_transactions 53.3 MB, all nine tables 55.7 MB. 200 MiB is about four times the largest
  # table, so any question that reads all of gold fits with room for a self-join and growth,
  # and a runaway query stops at about a tenth of a cent.
  athena_bytes_cutoffs = {
    agent = 200 * 1024 * 1024
  }
}

# --- Databases ---------------------------------------------------------------------------------

resource "aws_glue_catalog_database" "dbt" {
  for_each = local.dbt_databases

  name         = each.key
  description  = each.value
  location_uri = "s3://${local.bucket_names["lakehouse"]}/warehouse/${each.key}.db"
}

resource "aws_glue_catalog_database" "truth" {
  name         = local.truth_db
  description  = "Truth: the simulator's clean batches, read only by reconciliation (ADR 0017)"
  location_uri = "${local.truth_root}/"
}

# Each reconcile's copy of the truth tables (ADR 0024): dbt creates and replaces them under
# lhs-reconcile, one database per reconcile target. Athena writes their data where the
# lhs-reconcile workgroup enforces its results, under tables/, which only that role can read
# (and the ops/athena/ lifecycle rule expires).
locals {
  truth_copies_location = "s3://${local.bucket_names["ops"]}/${local.athena_results_prefix}/reconcile/tables/"
  truth_copies_dbs = {
    lhs_reconcile     = "reconcile target"
    lhs_reconcile_dev = "reconcile_dev target"
  }
}

resource "aws_glue_catalog_database" "truth_copies" {
  for_each = local.truth_copies_dbs

  name         = each.key
  description  = "Truth copies for one reconcile run, ${each.value} (ADR 0024)"
  location_uri = local.truth_copies_location
}

# --- Truth tables ------------------------------------------------------------------------------
# Partitioned on dt (a yyyy-MM-dd string; filter with the same format, `dt >= '2026-11-01'`).
# The partitions are registered in Glue by scripts/sim_run.sh after each truth upload (ADR 0025),
# not projected: projection made Athena list every day since the spec's first day, empty or not,
# on every full-history read (~2,520 prefixes a table, under half with data). Partitions are
# catalog data, not Terraform resources: an update here keeps them, a rebuild starts without
# them and the backfill's upload registers them again.

resource "aws_glue_catalog_table" "truth" {
  for_each = local.truth_tables

  name          = each.key
  database_name = aws_glue_catalog_database.truth.name
  description   = "Truth ${each.key}: clean rows, each version under its event day"
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL       = "TRUE"
    classification = "parquet"
  }

  partition_keys {
    name = "dt"
    type = "string"
  }

  storage_descriptor {
    location      = "${local.truth_root}/${each.key}/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    dynamic "columns" {
      for_each = each.value
      content {
        name = columns.value.name
        type = columns.value.type
      }
    }
  }
}

# --- Athena workgroups -------------------------------------------------------------------------

resource "aws_athena_workgroup" "lhs" {
  for_each = local.workgroups

  name          = "lhs-${each.key}"
  description   = each.value
  force_destroy = true # query history goes with the stack (ADR 0012)

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = lookup(local.athena_bytes_cutoffs, each.key, local.athena_bytes_cutoff)

    engine_version {
      selected_engine_version = "Athena engine version 3"
    }

    result_configuration {
      output_location = "s3://${local.bucket_names["ops"]}/${local.athena_results_prefix}/${each.key}/"

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}
