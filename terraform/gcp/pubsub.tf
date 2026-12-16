# The topic and its schema (D4, ADR 0051 to come). The schema is the generated Kafka contract
# itself, read with file(): no second copy (gcp/tests check this path). BINARY encoding is
# plain Avro, the Kafka value without the Glue registry's header.
locals {
  contract_path = "${path.module}/../../contracts/kafka/lhs.transactions.v2.avsc"
  contract      = jsondecode(file(local.contract_path))
}

resource "google_pubsub_schema" "transactions" {
  name       = "lhs.transactions.v2"
  type       = "AVRO"
  definition = file(local.contract_path)

  depends_on = [google_project_service.this]
}

resource "google_pubsub_topic" "transactions" {
  name = "lhs-transactions"

  # Messages are stored in us-west1 only (D1). Without this Pub/Sub keeps them in the region
  # nearest the publisher: the stall drill's message sat in us-south1 (phase 5 design, "As built:
  # slice 3"). Persistence only: publishes from elsewhere are still accepted and routed here.
  message_storage_policy {
    allowed_persistence_regions = [var.region]
  }

  # A message that matches no revision is refused at publish with INVALID_ARGUMENT (G6).
  schema_settings {
    schema   = google_pubsub_schema.transactions.id
    encoding = "BINARY"
  }
}

# Undeliverable messages, after max_delivery_attempts (D7). No schema: a dead-lettered message
# is the original bytes plus attributes saying why.
resource "google_pubsub_topic" "dead" {
  name = "lhs-transactions-dead"

  # Messages are stored in us-west1 only (D1). Without this Pub/Sub keeps them in the region
  # nearest the publisher: the stall drill's message sat in us-south1 (phase 5 design, "As built:
  # slice 3"). Persistence only: publishes from elsewhere are still accepted and routed here.
  message_storage_policy {
    allowed_persistence_regions = [var.region]
  }

  depends_on = [google_project_service.this]
}

# A topic with no subscription drops what is published to it, so the dead-letter topic gets one
# that keeps its messages for a week, to be read (gcloud pubsub subscriptions pull) or alerted on.
resource "google_pubsub_subscription" "dead" {
  name                       = "lhs-transactions-dead"
  topic                      = google_pubsub_topic.dead.id
  message_retention_duration = "604800s"
  ack_deadline_seconds       = 60

  expiration_policy {
    ttl = "" # never expires
  }
}

# The BigQuery subscription (D3 C, D5): no code between Pub/Sub and the table. use_topic_schema
# maps the Avro fields to the table's columns by name; write_metadata adds message_id,
# publish_time, attributes and subscription_name, which gcp check uses for duplicates.
resource "google_pubsub_subscription" "bigquery" {
  name  = "lhs-transactions-bq"
  topic = google_pubsub_topic.transactions.id

  bigquery_config {
    table               = "${google_bigquery_table.transactions_raw.project}.${google_bigquery_table.transactions_raw.dataset_id}.${google_bigquery_table.transactions_raw.table_id}"
    use_topic_schema    = true
    write_metadata      = true
    drop_unknown_fields = false # a field the table lacks is an error, not a silent drop
  }

  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.dead.id
    max_delivery_attempts = 5 # the minimum (G7): a table error doesn't heal by retrying
  }

  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "600s"
  }

  expiration_policy {
    ttl = ""
  }

  depends_on = [
    google_bigquery_table_iam_member.pubsub_writes_raw,
    google_pubsub_topic_iam_member.pubsub_dead_letters,
  ]
}
