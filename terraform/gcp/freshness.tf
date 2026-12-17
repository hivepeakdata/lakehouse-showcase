# Slice 4 (D7's last bullet, ADR 0055): the cross-cloud freshness function. Every hour, Cloud
# Scheduler calls a Cloud Run function that reads AWS's done/ markers, BigQuery and Snowflake as
# one keyless service account, lhs-freshness, and logs fresh | stale | error. A log-based metric
# and an alert policy turn anything but fresh into an email on slice 3's channel.
#
# No key on any of the three clouds:
# - GCP: lhs-freshness is the function's runtime identity; Google mints its tokens.
# - AWS: the role lhs-freshness (terraform/lakehouse/freshness.tf) trusts Google's ID tokens for
#   this account's unique id (accounts.google.com:sub and :aud) and our audience (:oaud), through
#   STS AssumeRoleWithWebIdentity.
# - Snowflake: the service user LHS_FRESHNESS has WORKLOAD_IDENTITY = (TYPE = GCP, SUBJECT = the
#   same unique id) (snowflake/sql/40_freshness.sql, `sf setup freshness`).
#
# Off until freshness_enabled = true. freshness_paused pauses the schedule and disables the
# alert policy, for a build in steps or a destroyed lakehouse root (ADR 0012).

locals {
  freshness      = var.freshness_enabled ? 1 : 0
  freshness_name = "lhs-freshness"
  # The audience of the Google ID token AWS receives, pinned in the role's trust as
  # accounts.google.com:oaud. Any fixed string works; naming the use keeps a token minted for
  # something else (Snowflake's audience is snowflakecomputing.com) from assuming the role.
  freshness_aws_audience = "lhs-freshness-aws"

  freshness_services = toset([
    "artifactregistry.googleapis.com", # the function's image
    "cloudbuild.googleapis.com",       # builds it from source
    "cloudfunctions.googleapis.com",
    "cloudscheduler.googleapis.com",
    "logging.googleapis.com", # the log-based metric
    "run.googleapis.com",     # Cloud Run functions run on Cloud Run
  ])
}

# Their own resource set, not more entries in google_project_service.this: adding to that set
# defers every data source depending on it to apply time (slice 3's finding).
resource "google_project_service" "freshness" {
  for_each           = var.freshness_enabled ? local.freshness_services : toset([])
  service            = each.value
  disable_on_destroy = false
}

# --- identities: three service accounts, no keys (the org policy refuses them, ADR 0049) ----

# The function's runtime identity: reads lhs_gcp and runs query jobs, as lhs-check does. Its
# unique id is what AWS and Snowflake trust.
resource "google_service_account" "freshness" {
  count        = local.freshness
  account_id   = local.freshness_name
  display_name = "freshness function (slice 4): reads BigQuery, AWS done/, Snowflake"

  depends_on = [google_project_service.this]
}

resource "google_bigquery_dataset_iam_member" "freshness_reads" {
  count      = local.freshness
  dataset_id = google_bigquery_dataset.lhs_gcp.dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = google_service_account.freshness[0].member
}

resource "google_project_iam_member" "freshness_runs_queries" {
  count   = local.freshness
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = google_service_account.freshness[0].member
}

# The build's identity. Cloud Run functions build the source with Cloud Build; without this,
# the build runs as the Compute Engine default service account, which new organizations no
# longer grant Editor and which every other build would share. This one may read the source
# bucket, push to one repository and write build logs, nothing else.
resource "google_service_account" "freshness_build" {
  count        = local.freshness
  account_id   = "${local.freshness_name}-build"
  display_name = "builds the freshness function (slice 4)"

  depends_on = [google_project_service.this]
}

resource "google_project_iam_member" "freshness_build_logs" {
  count   = local.freshness
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = google_service_account.freshness_build[0].member
}

# The scheduler's identity: may invoke the function and nothing else. Cloud Scheduler signs
# each call with an OIDC token for it, so the function is never public.
resource "google_service_account" "freshness_invoker" {
  count        = local.freshness
  account_id   = "${local.freshness_name}-invoker"
  display_name = "Cloud Scheduler calls the freshness function (slice 4)"

  depends_on = [google_project_service.this]
}

# --- the function -----------------------------------------------------------------------------

resource "google_storage_bucket" "functions" {
  count    = local.freshness
  name     = "${var.project_id}-lhs-functions"
  location = upper(var.region)

  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true

  # The build reads the zip once; older zips are only history.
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

# The build doesn't read our bucket: Cloud Functions' service agent copies the zip into a bucket
# of its own, gcf-v2-sources-<project number>-<region>, and the build reads that copy. Found by
# the first apply ("Access to bucket gcf-v2-sources-... denied. You must grant Storage Object
# Viewer permission to lhs-freshness-build"). Google creates that bucket on the first deploy in
# the region, even a failed one, so on a project rebuilt from nothing the first apply fails at
# the function (and this grant) and a second apply completes (runbooks/gcp.md, section 12).
resource "google_storage_bucket_iam_member" "freshness_build_reads_source" {
  count  = local.freshness
  bucket = "gcf-v2-sources-${data.google_project.this.number}-${var.region}"
  role   = "roles/storage.objectViewer"
  member = google_service_account.freshness_build[0].member
}

resource "google_artifact_registry_repository" "functions" {
  count         = local.freshness
  repository_id = "lhs-functions"
  location      = var.region
  format        = "DOCKER"
  description   = "The freshness function's images (slice 4)"

  # Images cost storage past Artifact Registry's free 0.5 GB: keep the last three builds.
  cleanup_policy_dry_run = false
  cleanup_policies {
    id     = "keep-recent"
    action = "KEEP"
    most_recent_versions {
      keep_count = 3
    }
  }
  cleanup_policies {
    id     = "delete-older"
    action = "DELETE"
    condition {
      tag_state = "ANY"
    }
  }

  depends_on = [google_project_service.freshness]
}

resource "google_artifact_registry_repository_iam_member" "freshness_build_pushes" {
  count      = local.freshness
  location   = google_artifact_registry_repository.functions[0].location
  repository = google_artifact_registry_repository.functions[0].name
  role       = "roles/artifactregistry.writer"
  member     = google_service_account.freshness_build[0].member
}

# The function's source: gcp/freshness/, zipped. Its own folder, not the gcp/ package, so the
# deployed function carries three clients and no simulator; gcp/tests tests it (ADR 0055).
data "archive_file" "freshness" {
  count       = local.freshness
  type        = "zip"
  output_path = "${path.module}/.build/freshness.zip"

  dynamic "source" {
    for_each = toset(["main.py", "freshness.py", "requirements.txt"])
    content {
      content  = file("${path.module}/../../gcp/freshness/${source.value}")
      filename = source.value
    }
  }
}

resource "google_storage_bucket_object" "freshness" {
  count = local.freshness
  # Named by content, so a code change is a new object and redeploys the function.
  name   = "freshness/${data.archive_file.freshness[0].output_md5}.zip"
  bucket = google_storage_bucket.functions[0].name
  source = data.archive_file.freshness[0].output_path
}

resource "google_cloudfunctions2_function" "freshness" {
  count    = local.freshness
  name     = local.freshness_name
  location = var.region

  description = "Cross-cloud freshness: AWS done/ markers, BigQuery and Snowflake agree on every replayed day (phase 5 slice 4, ADR 0055)"

  build_config {
    runtime           = "python312"
    entry_point       = "check"
    service_account   = google_service_account.freshness_build[0].id
    docker_repository = google_artifact_registry_repository.functions[0].id

    source {
      storage_source {
        bucket = google_storage_bucket.functions[0].name
        object = google_storage_bucket_object.freshness[0].name
      }
    }
  }

  service_config {
    service_account_email = google_service_account.freshness[0].email
    max_instance_count    = 1 # one run an hour; never two at once
    available_memory      = "512Mi"
    timeout_seconds       = 180
    ingress_settings      = "ALLOW_ALL" # Cloud Scheduler isn't internal traffic; IAM guards it

    all_traffic_on_latest_revision = true

    environment_variables = {
      GCP_PROJECT       = var.project_id
      BQ_TABLE          = "${var.project_id}.${google_bigquery_table.transactions_raw.dataset_id}.${google_bigquery_table.transactions_raw.table_id}"
      AWS_ROLE_ARN      = "arn:aws:iam::${var.aws_account_id}:role/${local.freshness_name}"
      AWS_AUDIENCE      = local.freshness_aws_audience
      AWS_OPS_BUCKET    = "lhs-${var.aws_account_id}-ops"
      AWS_REGION        = "us-west-2"
      SNOWFLAKE_ACCOUNT = coalesce(var.snowflake_account, "")
      SNOWFLAKE_UNTIL   = var.snowflake_until
      EXEMPT_DAYS       = join(",", var.freshness_exempt_days)
      SETTLE_MINUTES    = "30"
    }
  }

  depends_on = [
    google_project_service.freshness,
    google_project_iam_member.freshness_build_logs,
    google_storage_bucket_iam_member.freshness_build_reads_source,
    google_artifact_registry_repository_iam_member.freshness_build_pushes,
  ]
}

resource "google_cloud_run_service_iam_member" "freshness_invoker" {
  count    = local.freshness
  location = google_cloudfunctions2_function.freshness[0].location
  service  = google_cloudfunctions2_function.freshness[0].name
  role     = "roles/run.invoker"
  member   = google_service_account.freshness_invoker[0].member
}

# Hourly, at minute 17 (UTC), off the hour so it doesn't meet anything else on the hour.
resource "google_cloud_scheduler_job" "freshness" {
  count       = local.freshness
  name        = local.freshness_name
  region      = var.region
  description = "Runs the cross-cloud freshness check (phase 5 slice 4)"
  schedule    = "17 * * * *"
  time_zone   = "Etc/UTC"
  paused      = var.freshness_paused

  # No retry_config: retries default to 0, and the next hour is the retry. (Setting retry_count
  # = 0 explicitly is a perpetual diff: Google stores no block for it. Found by the first plan
  # after apply.)
  attempt_deadline = "180s"

  http_target {
    http_method = "POST"
    uri         = google_cloudfunctions2_function.freshness[0].service_config[0].uri

    oidc_token {
      service_account_email = google_service_account.freshness_invoker[0].email
      audience              = google_cloudfunctions2_function.freshness[0].service_config[0].uri
    }
  }

  depends_on = [google_project_service.freshness, google_cloud_run_service_iam_member.freshness_invoker]
}

# --- the alert --------------------------------------------------------------------------------

# One count per run, labelled by its verdict, from the function's own log line
# (gcp/freshness/freshness.py, Report.log_entry).
resource "google_logging_metric" "freshness" {
  count = local.freshness
  name  = "lhs_freshness_runs"
  filter = join(" AND ", [
    "resource.type = \"cloud_run_revision\"",
    "resource.labels.service_name = \"${local.freshness_name}\"",
    "jsonPayload.event = \"lhs_freshness\"",
  ])

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"
    labels {
      key         = "status"
      value_type  = "STRING"
      description = "fresh, stale or error"
    }
  }
  label_extractors = {
    status = "EXTRACT(jsonPayload.status)"
  }

  depends_on = [google_project_service.freshness]
}

locals {
  freshness_metric = var.freshness_enabled ? "logging.googleapis.com/user/${google_logging_metric.freshness[0].name}" : ""
}

resource "google_monitoring_alert_policy" "freshness" {
  count        = local.freshness
  display_name = "lhs: clouds disagree (freshness)"
  combiner     = "OR"
  severity     = "WARNING"
  # Paused means deliberately not running (a build in steps, the lakehouse destroyed): no alert.
  enabled = !var.freshness_paused

  # A run found a rule broken or couldn't read a cloud. Summed over 65 minutes, one run an hour
  # keeps the condition true while every run fails, and it clears within 65 minutes of the
  # first fresh run.
  conditions {
    display_name = "a freshness run was stale or failed"
    condition_threshold {
      filter = join(" AND ", [
        "resource.type = \"cloud_run_revision\"",
        "metric.type = \"${local.freshness_metric}\"",
        "metric.label.status != \"fresh\"",
      ])
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "60s" # Monitoring refuses 0s with evaluation_missing_data (first apply)

      aggregations {
        alignment_period     = "3900s"
        per_series_aligner   = "ALIGN_SUM"
        cross_series_reducer = "REDUCE_SUM"
      }

      trigger {
        count = 1
      }

      evaluation_missing_data = "EVALUATION_MISSING_DATA_INACTIVE"
    }
  }

  # No run at all for three hours: the scheduler, the function or its deployment is broken, and
  # a check that doesn't run is not evidence of anything.
  conditions {
    display_name = "no freshness run for 3 hours"
    condition_absent {
      filter = join(" AND ", [
        "resource.type = \"cloud_run_revision\"",
        "metric.type = \"${local.freshness_metric}\"",
      ])
      duration = "10800s"

      aggregations {
        alignment_period     = "3600s"
        per_series_aligner   = "ALIGN_SUM"
        cross_series_reducer = "REDUCE_SUM"
      }

      trigger {
        count = 1
      }
    }
  }

  alert_strategy {
    auto_close           = "7200s"
    notification_prompts = ["OPENED", "CLOSED"]
  }

  notification_channels = [google_monitoring_notification_channel.owner.id]

  documentation {
    mime_type = "text/markdown"
    subject   = "lhs: AWS, BigQuery and Snowflake disagree on a replayed day"
    content   = <<-EOT
      The hourly freshness check (lhs-freshness) found a replayed landing day that BigQuery and
      Snowflake don't hold the same number of messages for, or that AWS hasn't finished (no
      done/ marker on or after it), or it couldn't read one of the three clouds. Its log line
      names the day and the rule: Logs Explorer, resource "Cloud Run Revision" lhs-freshness,
      jsonPayload.event="lhs_freshness".

      - A count difference: run `gcp check --from <day>`; a file Snowpipe refused shows there.
      - "snowflake unreadable" before ${var.snowflake_until}: the trial's $400 credit may have
        run out early. If so, set snowflake_until to that day in terraform/gcp/terraform.tfvars
        and apply: the function then checks AWS and BigQuery only.
      - "aws unreadable": the lakehouse root may be destroyed (ADR 0012); set
        freshness_paused = true and apply until it is rebuilt.
      Runbook: docs/runbooks/gcp.md, "The freshness function".
    EOT
  }

  depends_on = [google_project_service.monitoring]
}
