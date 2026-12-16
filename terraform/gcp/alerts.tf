# D7's alerts (slice 3, ADR 0054): two Cloud Monitoring policies, each emailing the owner.
#
# - "stalled": a delivery subscription has a message waiting longer than it ever should. It
#   answers "is the path moving?".
# - "dead letter": a subscription gave up on a message and forwarded it to lhs-transactions-dead.
#   It answers "did something fail?".
#
# The two are placed so one event raises one of them, not both: a poison message reaches the
# dead-letter topic in about two minutes (106 s in slice 2: five attempts, and Pub/Sub doesn't
# back off on schema errors), well under the stall threshold. A lost grant, a deleted bucket or
# table, or Snowflake not pulling keeps every message in the backlog and dead-letters nothing
# (Pub/Sub's troubleshooting pages for Cloud Storage and BigQuery subscriptions), so only the
# stall alert sees it.
#
# Metrics, as Google lists them (read 2026-12-16): oldest_unacked_message_age_by_region is a
# GAUGE in seconds, the regional form Pub/Sub's monitoring page recommends over the global one;
# dead_letter_message_count is a DELTA. Both are sampled every 60 s and visible after up to 120 s
# and 240 s; alert evaluation adds up to 5.5 minutes. So an email comes 5 to 10 minutes after
# the condition is true, which sets how long the drills wait, not what the thresholds are.

locals {
  alert_email = coalesce(var.alert_email, trimprefix(var.owner_member, "user:"))

  # The subscriptions whose backlog must keep moving. Snowflake's notification subscription is
  # watched once Snowflake is wired (snowflake_gcs): if the pipe is paused, its integration
  # broken, or the trial over, nobody pulls the file announcements, and this is the only alert
  # on GCP's side that sees Snowflake stop.
  watched_subscriptions = concat(
    [google_pubsub_subscription.bigquery.name, google_pubsub_subscription.gcs.name],
    var.snowflake_gcs == null ? [] : [google_pubsub_subscription.gcs_notify_snowflake.name],
  )
  delivery_subscriptions = [google_pubsub_subscription.bigquery.name, google_pubsub_subscription.gcs.name]

  # The threshold, in seconds. Normal is under two minutes: the BigQuery subscription acks within
  # seconds, the Cloud Storage one when its file closes (max_duration 60 s) and is written, and
  # Snowflake pulls an announcement within 20 s once its channel is warm (4.5 minutes for the
  # very first pull, slice 2). A replay at --speed 0 publishes a whole day in about 2 s, so it
  # makes a burst, not a long backlog; at --speed 1 the backlog is steady at about a minute.
  # An idle topic has no backlog and reports age 0. Ten minutes is five times the normal
  # worst case, longer than a poison message takes to be dead-lettered, and a thousand times
  # shorter than the 7-day retention after which messages would be lost.
  stall_threshold_s = 600
}

resource "google_monitoring_notification_channel" "owner" {
  display_name = "lhs owner (email)"
  type         = "email"
  labels = {
    email_address = local.alert_email
  }

  depends_on = [google_project_service.monitoring]
}

resource "google_monitoring_alert_policy" "stalled" {
  display_name = "lhs: Pub/Sub subscription stalled"
  combiner     = "OR"
  severity     = "WARNING"

  conditions {
    display_name = "oldest unacked message older than ${local.stall_threshold_s / 60} minutes"

    condition_threshold {
      filter = join(" AND ", [
        "resource.type = \"pubsub_subscription\"",
        "metric.type = \"pubsub.googleapis.com/subscription/oldest_unacked_message_age_by_region\"",
        "resource.label.subscription_id = one_of(${join(", ", [for s in local.watched_subscriptions : "\"${s}\""])})",
      ])
      comparison      = "COMPARISON_GT"
      threshold_value = local.stall_threshold_s
      duration        = "60s"

      # Per subscription and region (no cross-series reducer), so each incident names the
      # subscription that stalled.
      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }

      trigger {
        count = 1
      }

      # Pub/Sub's metrics have occasional gaps (its monitoring page), and a subscription with
      # nothing to report is not stalled: missing data closes an incident, never opens one.
      evaluation_missing_data = "EVALUATION_MISSING_DATA_INACTIVE"
    }
  }

  alert_strategy {
    auto_close           = "1800s"
    notification_prompts = ["OPENED", "CLOSED"]
  }

  notification_channels = [google_monitoring_notification_channel.owner.id]

  documentation {
    mime_type = "text/markdown"
    subject   = "lhs: a Pub/Sub subscription has stopped delivering"
    content   = <<-EOT
      A subscription on lhs-transactions (or Snowflake's notification subscription) has had a
      message waiting more than ${local.stall_threshold_s / 60} minutes. Nothing is lost yet:
      messages are kept 7 days. Look at the subscription's state in the console (Pub/Sub >
      Subscriptions): "Bucket permission denied", "Table not found" and the like name the cause.
      For lhs-gcs-notify-snowflake, check the pipe (SYSTEM$PIPE_STATUS) and the trial.
      Runbook: docs/runbooks/gcp.md, "Alerts".
    EOT
  }

  depends_on = [google_project_service.monitoring]
}

resource "google_monitoring_alert_policy" "dead_letter" {
  display_name = "lhs: message dead-lettered"
  combiner     = "OR"
  severity     = "ERROR"

  conditions {
    display_name = "a message was forwarded to lhs-transactions-dead"

    condition_threshold {
      filter = join(" AND ", [
        "resource.type = \"pubsub_subscription\"",
        "metric.type = \"pubsub.googleapis.com/subscription/dead_letter_message_count\"",
        "resource.label.subscription_id = one_of(${join(", ", [for s in local.delivery_subscriptions : "\"${s}\""])})",
      ])
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "60s"

      # A count of events, sparse: summed over a rolling 5 minutes, one forwarded message keeps
      # the condition true for 5 minutes, long enough to outlast the 60 s duration and the
      # metric's gaps, and then the sum falls back to nothing and the incident closes.
      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_SUM"
      }

      trigger {
        count = 1
      }

      evaluation_missing_data = "EVALUATION_MISSING_DATA_INACTIVE"
    }
  }

  alert_strategy {
    auto_close           = "1800s"
    notification_prompts = ["OPENED", "CLOSED"]
  }

  notification_channels = [google_monitoring_notification_channel.owner.id]

  documentation {
    mime_type = "text/markdown"
    subject   = "lhs: a message reached the dead-letter topic"
    content   = <<-EOT
      A subscription on lhs-transactions gave up on a message after 5 attempts. It is kept 7
      days on the subscription lhs-transactions-dead, with Pub/Sub's reason in its attributes
      (CloudPubSubDeadLetterSourceDeliveryErrorMessage). Read it with
      `gcloud pubsub subscriptions pull lhs-transactions-dead --limit 10` (without --auto-ack).
      A message with a `probe` attribute is a test (gcp dead-letter). Runbook:
      docs/runbooks/gcp.md, "Alerts".
    EOT
  }

  depends_on = [google_project_service.monitoring]
}
