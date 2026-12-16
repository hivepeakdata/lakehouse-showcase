# Least privilege for Pub/Sub's service agent (D2): write on exactly one table, publish on the
# dead-letter topic, and subscriber on the one subscription it forwards from (G4, G7).
locals {
  pubsub_agent = "serviceAccount:service-${data.google_project.this.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
}

resource "google_bigquery_table_iam_member" "pubsub_writes_raw" {
  dataset_id = google_bigquery_table.transactions_raw.dataset_id
  table_id   = google_bigquery_table.transactions_raw.table_id
  role       = "roles/bigquery.dataEditor"
  member     = local.pubsub_agent

  depends_on = [google_project_service.this]
}

resource "google_pubsub_topic_iam_member" "pubsub_dead_letters" {
  topic  = google_pubsub_topic.dead.id
  role   = "roles/pubsub.publisher"
  member = local.pubsub_agent
}

resource "google_pubsub_subscription_iam_member" "pubsub_forwards_from_bq" {
  subscription = google_pubsub_subscription.bigquery.id
  role         = "roles/pubsub.subscriber"
  member       = local.pubsub_agent
}

# gcp check's identity (D6): read-only on lhs_gcp and allowed to run query jobs, nothing else.
# It has no key: the owner impersonates it with short-lived tokens (gcp check --impersonate),
# so the check can't write even though the owner can.
resource "google_service_account" "check" {
  account_id   = "lhs-check"
  display_name = "gcp check (read-only, D6)"

  depends_on = [google_project_service.this]
}

resource "google_bigquery_dataset_iam_member" "check_reads" {
  dataset_id = google_bigquery_dataset.lhs_gcp.dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = google_service_account.check.member
}

resource "google_project_iam_member" "check_runs_queries" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = google_service_account.check.member
}

resource "google_service_account_iam_member" "owner_impersonates_check" {
  service_account_id = google_service_account.check.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = var.owner_member
}
