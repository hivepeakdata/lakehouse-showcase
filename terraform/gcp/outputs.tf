output "topic" {
  description = "sim stream --sink pubsub --topic"
  value       = google_pubsub_topic.transactions.id
}

output "bigquery_table" {
  description = "gcp check reads this"
  value       = "${google_bigquery_table.transactions_raw.project}.${google_bigquery_table.transactions_raw.dataset_id}.${google_bigquery_table.transactions_raw.table_id}"
}

output "check_service_account" {
  description = "gcp check --impersonate"
  value       = google_service_account.check.email
}

output "avro_bucket" {
  description = "The Cloud Storage subscription's bucket; sf setup gcp-trust's stage URL"
  value       = google_storage_bucket.avro.name
}

output "gcs_notify_subscription" {
  description = "Snowflake's notification integration pulls this (GCP_PUBSUB_SUBSCRIPTION_NAME)"
  value       = google_pubsub_subscription.gcs_notify_snowflake.id
}

output "freshness_trust" {
  description = "Slice 4: what AWS and Snowflake trust. gcp_freshness for terraform/lakehouse/terraform.tfvars, and the unique id for `sf setup freshness --subject`."
  value = var.freshness_enabled ? {
    subject  = google_service_account.freshness[0].unique_id
    audience = local.freshness_aws_audience
  } : null
}

output "freshness_function_uri" {
  description = "Slice 4: the function's URL (invoke by hand with the owner's identity token)."
  value       = var.freshness_enabled ? google_cloudfunctions2_function.freshness[0].service_config[0].uri : null
}
