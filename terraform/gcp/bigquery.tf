# Dataset lhs_gcp and table transactions_raw (D5). Terraform creates the table, unlike Athena's
# (dbt creates those): here it is the subscription's target, so its schema is infrastructure.
#
# The columns are derived from the contract, not written out: each Avro field ["null", T] becomes
# a NULLABLE column of T's BigQuery type (the mapping Pub/Sub documents, G4). An Avro type with no
# entry in the map fails the plan, so a contract change can't slip through unmapped.
locals {
  bq_types = {
    string             = "STRING"
    long               = "INT64"
    boolean            = "BOOL"
    decimal            = "NUMERIC"
    "timestamp-micros" = "TIMESTAMP"
    date               = "DATE"
  }

  contract_columns = [
    for f in local.contract.fields : {
      name        = f.name
      type        = local.bq_types[try(f.type[1].logicalType, f.type[1])]
      mode        = "NULLABLE"
      description = try("pii: ${f["lhs.pii"]}", "")
    }
  ]

  # What write_metadata adds (G4).
  metadata_columns = [
    { name = "subscription_name", type = "STRING", mode = "NULLABLE", description = "Pub/Sub metadata" },
    { name = "message_id", type = "STRING", mode = "NULLABLE", description = "Pub/Sub metadata: at-least-once delivery may repeat it" },
    { name = "publish_time", type = "TIMESTAMP", mode = "NULLABLE", description = "Pub/Sub metadata" },
    { name = "attributes", type = "JSON", mode = "NULLABLE", description = "Pub/Sub metadata: transaction_id and the schema revision" },
  ]
}

resource "google_bigquery_dataset" "lhs_gcp" {
  dataset_id  = "lhs_gcp"
  location    = var.region
  description = "Phase 5: transactions landed from Pub/Sub, raw (D5)."

  # Disposable like the lakehouse (ADR 0012): the data is a replay of landing.
  delete_contents_on_destroy = true

  depends_on = [google_project_service.this]
}

resource "google_bigquery_table" "transactions_raw" {
  dataset_id          = google_bigquery_dataset.lhs_gcp.dataset_id
  table_id            = "transactions_raw"
  description         = "Landing rows of transactions as published to lhs-transactions: raw, duplicates kept (D5)."
  deletion_protection = false
  schema              = jsonencode(concat(local.contract_columns, local.metadata_columns))

  # Partitioned by when Pub/Sub received the message (D5); clustered by the landing day, which is
  # what gcp check filters on.
  time_partitioning {
    type  = "DAY"
    field = "publish_time"
  }
  clustering = ["_landing_date"]
}
