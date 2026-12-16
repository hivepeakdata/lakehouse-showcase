# Snowflake's side of the trust (D2, ADR 0049): two Google service accounts that Snowflake
# creates and holds, one per integration, each granted exactly what Snowpipe needs here. Their
# emails come from `sf setup gcp-trust` (DESC of the two integrations) into terraform.tfvars as
# snowflake_gcs, the way snowflake_trust carries Snowflake's IAM user to terraform/lakehouse.
# Nothing here exists until they are set: the bucket and subscriptions can be applied first.

# The storage integration reads files: storage.buckets.get, storage.objects.get and
# storage.objects.list on this bucket (S7), and nothing else. No predefined role is exactly that
# (objectViewer lacks buckets.get, legacyBucketReader lacks objects.get, and both together add
# more), so a custom role names the three. No create or delete: the stage never unloads, and
# the pipe never PURGEs (the lifecycle rule deletes files instead).
resource "google_project_iam_custom_role" "snowflake_reader" {
  count       = var.snowflake_gcs == null ? 0 : 1
  role_id     = "lhsSnowflakeGcsReader"
  title       = "Snowflake reads lhs Avro files"
  description = "Snowpipe's storage integration: list and read one bucket (phase 5 slice 2)."
  permissions = [
    "storage.buckets.get",
    "storage.objects.get",
    "storage.objects.list",
  ]

  depends_on = [google_project_service.this]
}

resource "google_storage_bucket_iam_member" "snowflake_reads_avro" {
  count  = var.snowflake_gcs == null ? 0 : 1
  bucket = google_storage_bucket.avro.name
  role   = google_project_iam_custom_role.snowflake_reader[0].name
  member = "serviceAccount:${var.snowflake_gcs.storage_service_account}"
}

# The notification integration pulls and acknowledges on its one subscription (S1).
resource "google_pubsub_subscription_iam_member" "snowflake_pulls_notifications" {
  count        = var.snowflake_gcs == null ? 0 : 1
  subscription = google_pubsub_subscription.gcs_notify_snowflake.id
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:${var.snowflake_gcs.notification_service_account}"
}

# Snowflake's docs ask for Monitoring Viewer on the subscription's project: Snowpipe reads the
# subscription's backlog metrics (without it, loading works and the pipe reports "no monitoring
# permission"). It is project-wide and read-only on metrics; there is no narrower grant for it.
resource "google_project_iam_member" "snowflake_reads_metrics" {
  count   = var.snowflake_gcs == null ? 0 : 1
  project = var.project_id
  role    = "roles/monitoring.viewer"
  member  = "serviceAccount:${var.snowflake_gcs.notification_service_account}"
}
