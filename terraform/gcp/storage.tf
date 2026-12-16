# Slice 2: the second fan-out branch (D3 C, ADR 0050). A Cloud Storage subscription batches the
# topic's messages into Avro files in one bucket, and Snowpipe loads each file once into
# LHS_GCP.RAW.TRANSACTIONS, told about it by a GCS notification on a pull subscription
# (auto-ingest; phase 5 design, "As built: slice 2").

locals {
  avro_prefix = "transactions/"
}

# The files are a hand-off, not a store: Snowflake and landing keep the data, so files are
# deleted after 30 days (D5; Terraform section). 30 days is longer than Snowpipe's 14-day load
# history and ALTER PIPE ... REFRESH's 7 days, so a file is never gone before Snowflake could
# still be asked to load it, and a failed file stays readable for gcp check (ADR 0052).
resource "google_storage_bucket" "avro" {
  name     = "${var.project_id}-lhs-landing"
  location = upper(var.region)

  uniform_bucket_level_access = true # IAM only, no object ACLs
  public_access_prevention    = "enforced"
  force_destroy               = true # disposable like the lakehouse (ADR 0012)

  versioning {
    enabled = false # an overwrite is a new file for Snowpipe's purposes anyway; nothing to keep
  }

  lifecycle_rule {
    condition {
      age = 30
    }
    action {
      type = "Delete"
    }
  }

  depends_on = [google_project_service.this]
}

# Pub/Sub's service agent writes the files: Storage Object Creator (create, no read, no delete)
# and Storage Legacy Bucket Reader (the bucket's metadata), both on this one bucket, the two
# roles Google names for a Cloud Storage subscription (G5).
#
# drill_stall_gcs removes Object Creator alone, the realistic failure (a lost grant): Pub/Sub then
# puts the subscription in "Bucket permission denied" and keeps every message in its backlog,
# dead-lettering none (Pub/Sub's Cloud Storage troubleshooting page, read 2026-12-16). Putting the
# grant back resumes delivery with nothing lost: the stall alert's drill (ADR 0054).
resource "google_storage_bucket_iam_member" "pubsub_writes_avro" {
  for_each = toset(concat(
    ["roles/storage.legacyBucketReader"],
    var.drill_stall_gcs ? [] : ["roles/storage.objectCreator"],
  ))
  bucket = google_storage_bucket.avro.name
  role   = each.value
  member = local.pubsub_agent
}

resource "google_pubsub_subscription_iam_member" "pubsub_forwards_from_gcs" {
  subscription = google_pubsub_subscription.gcs.id
  role         = "roles/pubsub.subscriber"
  member       = local.pubsub_agent
}

# The Cloud Storage subscription. Avro with the topic's schema, so the files carry the contract's
# fields at the top level of each record, plus write_metadata's message_id, publish_time,
# attributes and subscription_name (G5): the same metadata the BigQuery side writes, so gcp check
# treats duplicates the same way on both.
#
# The batch window: a file closes after max_duration (1 to 10 minutes) or max_bytes, whichever
# comes first. Snowpipe has no per-file charge since 2025-12-08 (S4), and Cloud Storage's Class A
# writes cost $0.005 per 1,000, so at this volume the window is a latency choice, not a cost one.
# One minute, the minimum: a message is in Snowflake about two minutes after publish (a minute
# to close the file, then Snowpipe). Files are written only while messages arrive, so an idle
# topic writes nothing. At volume, max_bytes would close files first; Snowflake's advice of
# 100-250 MB files is about per-file overhead that no longer bills here.
resource "google_pubsub_subscription" "gcs" {
  name  = "lhs-transactions-gcs"
  topic = google_pubsub_topic.transactions.id

  cloud_storage_config {
    bucket          = google_storage_bucket.avro.name
    filename_prefix = local.avro_prefix
    filename_suffix = ".avro"
    max_duration    = "60s"
    max_bytes       = 100 * 1024 * 1024 # 100 MiB: closes a file early only at real volume

    avro_config {
      use_topic_schema = true
      write_metadata   = true
    }
  }

  # Writing a file rarely fails for one message's sake, but when the bucket refuses (a lost
  # grant, a deleted bucket) messages would otherwise retry for the 7-day retention and vanish.
  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.dead.id
    max_delivery_attempts = 5
  }

  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "600s"
  }

  expiration_policy {
    ttl = ""
  }

  depends_on = [
    google_storage_bucket_iam_member.pubsub_writes_avro,
    google_pubsub_topic_iam_member.pubsub_dead_letters,
  ]
}

# Auto-ingest (S1): Cloud Storage announces each finalized file on a topic, and Snowflake pulls
# the announcements from a subscription of its own (pull only; push isn't supported).
resource "google_pubsub_topic" "gcs_notify" {
  name = "lhs-gcs-notify"

  # Messages are stored in us-west1 only (D1). Without this Pub/Sub keeps them in the region
  # nearest the publisher: the stall drill's message sat in us-south1 (phase 5 design, "As built:
  # slice 3"). Persistence only: publishes from elsewhere are still accepted and routed here.
  message_storage_policy {
    allowed_persistence_regions = [var.region]
  }

  depends_on = [google_project_service.this]
}

data "google_storage_project_service_account" "gcs" {
  depends_on = [google_project_service.this]
}

# Cloud Storage's own service agent publishes the notifications: on this one topic only.
resource "google_pubsub_topic_iam_member" "gcs_notifies" {
  topic  = google_pubsub_topic.gcs_notify.id
  role   = "roles/pubsub.publisher"
  member = data.google_storage_project_service_account.gcs.member
}

resource "google_storage_notification" "avro_finalized" {
  bucket             = google_storage_bucket.avro.name
  topic              = google_pubsub_topic.gcs_notify.id
  payload_format     = "JSON_API_V1" # Snowpipe reads the file's name from the JSON body (S1)
  event_types        = ["OBJECT_FINALIZE"]
  object_name_prefix = local.avro_prefix

  depends_on = [google_pubsub_topic_iam_member.gcs_notifies]
}

resource "google_pubsub_subscription" "gcs_notify_snowflake" {
  name                       = "lhs-gcs-notify-snowflake"
  topic                      = google_pubsub_topic.gcs_notify.id
  ack_deadline_seconds       = 60
  message_retention_duration = "604800s" # 7 days: a paused pipe catches up within a week

  expiration_policy {
    ttl = ""
  }
}
