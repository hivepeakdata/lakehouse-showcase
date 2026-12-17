# Snowflake's side of the trust (D2, ADR 0049): two Google service accounts that Snowflake
# creates and holds, one per integration, each granted exactly what Snowpipe needs here. Their
# emails come from `sf setup gcp-trust` (DESC of the two integrations) into terraform.tfvars as
# snowflake_gcs, the way snowflake_trust carries Snowflake's IAM user to terraform/lakehouse.
# Nothing here exists until they are set: the bucket and subscriptions can be applied first.

# Domain restricted sharing. The organization enforces iam.allowedPolicyMemberDomains by default
# (organizations created on or after 2024-05-03), allowing only its own Cloud Identity customer,
# so the first apply's grants to Snowflake's accounts were refused ("do not belong to a permitted
# customer"). The legacy constraint takes customer IDs only, never one principal, and Snowflake's
# customer ID isn't ours to know. So, on this project only, the legacy constraint is replaced by
# the managed one, iam.managed.allowedPolicyMembers, which names principals: our organization
# (people, and the service agents of our resources: Pub/Sub's, Cloud Storage's) plus exactly
# Snowflake's two service accounts. As tight as before, with two named exceptions in code
# (phase 5 design, "As built: slice 2"; the owner chose this 2026-12-16).
#
# Google's service agents are named too. Google's page lists "all service agents associated with
# resources in your organization" among what an organization principal set allows, but says so
# without tying it to this constraint, and its legacy section says service agents "aren't
# considered part of your organization" (restrict-domains and domain-restricted-sharing, read
# 2026-12-16; no update date shown). Every agent binding here was made while the legacy policy
# still applied, so nothing had tested the managed one, and a rebuild must not depend on an
# untested reading. Naming the agents costs nothing.
resource "google_org_policy_policy" "legacy_domains_off" {
  count  = var.snowflake_gcs == null ? 0 : 1
  name   = "projects/${var.project_id}/policies/iam.allowedPolicyMemberDomains"
  parent = "projects/${var.project_id}"

  spec {
    rules {
      allow_all = "TRUE" # replaced by allowed_members below, never left alone
    }
  }

  depends_on = [google_org_policy_policy.allowed_members]
}

resource "google_org_policy_policy" "allowed_members" {
  count  = var.snowflake_gcs == null ? 0 : 1
  name   = "projects/${var.project_id}/policies/iam.managed.allowedPolicyMembers"
  parent = "projects/${var.project_id}"

  spec {
    rules {
      enforce = "TRUE"
      parameters = jsonencode({
        allowedPrincipalSets = [
          "//cloudresourcemanager.googleapis.com/organizations/${data.google_project.this.org_id}",
        ]
        allowedMemberSubjects = concat(
          [for e in values(var.snowflake_gcs) : "serviceAccount:${e}"],
          # Google's own service agents that this root grants roles to, named rather than
          # trusted to the organization's principal set (see above).
          [local.pubsub_agent, data.google_storage_project_service_account.gcs.member],
          # Slice 5 (beam.tf): Dataflow's and Compute Engine's agents, which Google grants
          # roles to itself when a job first runs.
          [local.dataflow_agent, local.compute_agent],
        )
      })
    }
  }

  depends_on = [google_project_service.this]
}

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

  depends_on = [google_org_policy_policy.legacy_domains_off]
}

# The notification integration pulls and acknowledges on its one subscription (S1).
resource "google_pubsub_subscription_iam_member" "snowflake_pulls_notifications" {
  count        = var.snowflake_gcs == null ? 0 : 1
  subscription = google_pubsub_subscription.gcs_notify_snowflake.id
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:${var.snowflake_gcs.notification_service_account}"

  depends_on = [google_org_policy_policy.legacy_domains_off]
}

# Snowflake's docs ask for Monitoring Viewer on the subscription's project: Snowpipe reads the
# subscription's backlog metrics (without it, loading works and the pipe reports "no monitoring
# permission"). It is project-wide and read-only on metrics; there is no narrower grant for it.
resource "google_project_iam_member" "snowflake_reads_metrics" {
  count   = var.snowflake_gcs == null ? 0 : 1
  project = var.project_id
  role    = "roles/monitoring.viewer"
  member  = "serviceAccount:${var.snowflake_gcs.notification_service_account}"

  depends_on = [google_org_policy_policy.legacy_domains_off]
}
