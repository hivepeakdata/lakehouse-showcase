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
