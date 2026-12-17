# Phase 5 slice 5 (ADR 0053): spend_by_minute in Beam, run on Dataflow only in a window.
#
# Here: what outlives a job. The job's own pull subscription, its output table, the worker's
# network and staging bucket, the worker's service account, and its grants. Not here: the job
# itself (scripts/beam_window.sh starts and drains it): a running job is not infrastructure to
# keep, and nothing in this file bills by the hour.
#
# The window is beam_window (like ADR 0029's streaming_enabled): the worker's grants exist only
# while it is true. One of them is broad by Google's design: with an event-time attribute,
# Dataflow creates and deletes a tracking subscription on the topic, which needs
# pubsub.subscriptions.create, .consume and .delete on the project. Project-wide consume would
# let the worker pull from Snowflake's notification subscription; between windows nothing holds it.

variable "beam_window" {
  description = "Slice 5's Dataflow window (ADR 0053): true grants the worker account what a job needs, false takes it away. Open it for a run, close it after the drain. Never left on."
  type        = bool
  default     = false
}

locals {
  beam_name     = "lhs-beam"
  beam_window   = var.beam_window ? 1 : 0
  dataflow_tags = ["dataflow"] # Dataflow tags its workers' VMs `dataflow`

  # Google's two agents behind a job: Dataflow's runs it, Compute Engine's makes the VMs.
  # Named in the managed member constraint (snowflake.tf), as slice 2 named Pub/Sub's and Cloud
  # Storage's, rather than resting on the organization's principal set.
  dataflow_agent = "serviceAccount:service-${data.google_project.this.number}@dataflow-service-producer-prod.iam.gserviceaccount.com"
  compute_agent  = "serviceAccount:service-${data.google_project.this.number}@compute-system.iam.gserviceaccount.com"
}

# --- APIs, and no default network --------------------------------------------------------------

# Enabling Compute Engine creates a `default` network with firewall rules open to the internet
# (SSH, RDP, ICMP from 0.0.0.0/0) unless this is enforced first. The organization doesn't
# enforce it (effective policy read 2026-12-17: `enforce: false`), so the project does.
resource "google_org_policy_policy" "skip_default_network" {
  name   = "projects/${var.project_id}/policies/compute.skipDefaultNetworkCreation"
  parent = "projects/${var.project_id}"

  spec {
    rules {
      enforce = "TRUE"
    }
  }

  depends_on = [google_project_service.this]
}

# Their own resource set, not entries in google_project_service.this (slice 3's finding).
resource "google_project_service" "beam" {
  for_each           = toset(["compute.googleapis.com", "dataflow.googleapis.com"])
  service            = each.value
  disable_on_destroy = false

  depends_on = [
    google_org_policy_policy.skip_default_network,
    google_org_policy_policy.allowed_members,
  ]
}

# --- network: one subnet, no public IPs ---------------------------------------------------------

# Workers get no external IP (the script passes --no_use_public_ips), so nothing reaches them
# from the internet and they reach Google's APIs, and the Dataflow container registry, through
# Private Google Access. They can't reach PyPI, which is why the pipeline's wheel declares no
# requirements (gcp/beam/pyproject.toml). No Cloud NAT: it would bill by the hour.
resource "google_compute_network" "beam" {
  name                    = local.beam_name
  auto_create_subnetworks = false

  depends_on = [google_project_service.beam]
}

resource "google_compute_subnetwork" "beam" {
  name                     = "${local.beam_name}-${var.region}"
  network                  = google_compute_network.beam.id
  region                   = var.region
  ip_cidr_range            = "10.20.0.0/24"
  private_ip_google_access = true
}

# Dataflow's workers talk to each other on TCP 12345-12346 (shuffle and streaming); Google's
# network page asks for this rule. Internal only: from workers, to workers. A one-worker job
# doesn't use it, but a second worker would hang without it.
resource "google_compute_firewall" "beam_workers" {
  name        = "${local.beam_name}-workers"
  network     = google_compute_network.beam.id
  direction   = "INGRESS"
  source_tags = local.dataflow_tags
  target_tags = local.dataflow_tags

  allow {
    protocol = "tcp"
    ports    = ["12345-12346"]
  }
}

# --- staging --------------------------------------------------------------------------------------

# --staging_location and --temp_location: the pipeline's wheel and Dataflow's own files. Kept a
# week: nothing in it is needed after the job.
resource "google_storage_bucket" "beam" {
  name     = "${var.project_id}-lhs-dataflow"
  location = upper(var.region)

  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true

  lifecycle_rule {
    condition {
      age = 7
    }
    action {
      type = "Delete"
    }
  }

  depends_on = [google_project_service.this]
}

# --- the input: the job's own subscription ---------------------------------------------------

# A pull subscription for the job alone, so it reads every message without taking any from the
# two delivery subscriptions (fan-out, ADR 0050). Between windows it fills with whatever is
# replayed; the script seeks it to the present before a job starts, so a job reads only the day
# replayed into its window. No dead-letter policy: the job acks what it can't decode and counts
# it (parse_errors), as Spark keeps such a row with _parse_error; nothing is redelivered for ever.
resource "google_pubsub_subscription" "beam" {
  name  = "lhs-transactions-beam"
  topic = google_pubsub_topic.transactions.id

  ack_deadline_seconds       = 60
  message_retention_duration = "604800s" # 7 days, the default, said out loud

  expiration_policy {
    ttl = "" # never: an idle subscription would otherwise be deleted after 31 days
  }
}

# --- the output -----------------------------------------------------------------------------------

# spend_by_minute as Beam writes it: one row per pane of one key (gcp/beam/src/lhs_beam/spend.py).
# Summed per (account_id, window_start, status), the rows are lhs_stream.spend_by_minute's one
# row. Created here, not by the job (CREATE_NEVER), like transactions_raw (D5).
resource "google_bigquery_table" "spend_by_minute" {
  dataset_id          = google_bigquery_dataset.lhs_gcp.dataset_id
  table_id            = "spend_by_minute"
  description         = "Slice 5 (ADR 0053): per account, one-minute event-time window and status, from Beam on Dataflow. One row per pane; sum per key for lhs_stream.spend_by_minute's row."
  deletion_protection = false

  schema = jsonencode([
    { name = "account_id", type = "STRING", mode = "NULLABLE" },
    { name = "window_start", type = "TIMESTAMP", mode = "REQUIRED", description = "updated_at truncated to the minute" },
    { name = "window_end", type = "TIMESTAMP", mode = "REQUIRED" },
    { name = "status", type = "STRING", mode = "NULLABLE" },
    { name = "events", type = "INT64", mode = "REQUIRED", description = "counted in the on-time pane" },
    { name = "amount", type = "NUMERIC", mode = "REQUIRED", description = "sum of amount in the on-time pane (signed: refunds are negative)" },
    { name = "late_events", type = "INT64", mode = "REQUIRED", description = "counted in a late pane" },
    { name = "late_amount", type = "NUMERIC", mode = "REQUIRED" },
    { name = "pane_index", type = "INT64", mode = "REQUIRED", description = "0 for the first pane of the key and window" },
    { name = "pane_timing", type = "STRING", mode = "REQUIRED", description = "ON_TIME or LATE" },
    { name = "_job_name", type = "STRING", mode = "REQUIRED", description = "the Dataflow job that wrote the row" },
    { name = "_written_at", type = "TIMESTAMP", mode = "REQUIRED" },
  ])

  time_partitioning {
    type  = "DAY"
    field = "window_start"
  }
  clustering = ["_job_name"]
}

# --- the worker: a keyless service account ---------------------------------------------------

resource "google_service_account" "beam" {
  account_id   = local.beam_name
  display_name = "Dataflow worker for slice 5's Beam pipeline (ADR 0053); granted only in a window"

  depends_on = [google_project_service.this]
}

# The three permissions Google lists for the tracking subscription, and nothing else. A custom
# role outlives windows: a deleted custom role keeps its id for days, so recreating it per window
# would fail.
resource "google_project_iam_custom_role" "beam_tracking" {
  role_id     = "lhsBeamTrackingSubscription"
  title       = "Dataflow tracking subscription (lhs-beam)"
  description = "Create, read and delete the tracking subscription Dataflow makes for an event-time attribute (ADR 0053)."
  permissions = [
    "pubsub.subscriptions.consume",
    "pubsub.subscriptions.create",
    "pubsub.subscriptions.delete",
  ]

  depends_on = [google_project_service.this]
}

resource "google_project_iam_member" "beam_worker" {
  count   = local.beam_window
  project = var.project_id
  role    = "roles/dataflow.worker"
  member  = google_service_account.beam.member
}

resource "google_project_iam_member" "beam_tracking" {
  count   = local.beam_window
  project = var.project_id
  role    = google_project_iam_custom_role.beam_tracking.id
  member  = google_service_account.beam.member
}

# pubsub.topics.attachSubscription on the topic, for the tracking subscription.
resource "google_pubsub_topic_iam_member" "beam_attaches" {
  count  = local.beam_window
  topic  = google_pubsub_topic.transactions.id
  role   = "roles/pubsub.subscriber"
  member = google_service_account.beam.member
}

resource "google_pubsub_subscription_iam_member" "beam_reads" {
  for_each     = var.beam_window ? toset(["roles/pubsub.subscriber", "roles/pubsub.viewer"]) : toset([])
  subscription = google_pubsub_subscription.beam.id
  role         = each.value # viewer: Google recommends it, so Dataflow can read the ack deadline
  member       = google_service_account.beam.member
}

resource "google_bigquery_table_iam_member" "beam_writes" {
  count      = local.beam_window
  dataset_id = google_bigquery_table.spend_by_minute.dataset_id
  table_id   = google_bigquery_table.spend_by_minute.table_id
  role       = "roles/bigquery.dataEditor"
  member     = google_service_account.beam.member
}

resource "google_storage_bucket_iam_member" "beam_stages" {
  count  = local.beam_window
  bucket = google_storage_bucket.beam.name
  role   = "roles/storage.objectAdmin"
  member = google_service_account.beam.member
}

output "beam" {
  description = "Slice 5: what scripts/beam_window.sh passes to the job."
  value = {
    window          = var.beam_window
    subscription    = google_pubsub_subscription.beam.id
    table           = "${var.project_id}:${google_bigquery_table.spend_by_minute.dataset_id}.${google_bigquery_table.spend_by_minute.table_id}"
    bucket          = google_storage_bucket.beam.name
    service_account = google_service_account.beam.email
    subnetwork      = "regions/${var.region}/subnetworks/${google_compute_subnetwork.beam.name}"
  }
}
