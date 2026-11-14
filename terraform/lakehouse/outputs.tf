output "bucket_names" {
  description = "Bucket name per zone."
  value       = local.bucket_names
}

output "simulator_writer_role_arn" {
  description = "Role the lhs-simulator CLI profile assumes (runbook step 10)."
  value       = aws_iam_role.simulator_writer.arn
}

output "bronze_job_names" {
  description = "Glue job name per bronze run mode."
  value       = { for k, j in aws_glue_job.bronze : k => j.name }
}

output "dbt_role_arn" {
  description = "Role the lhs-dbt CLI profile assumes (pipeline: bronze to silver and gold)."
  value       = aws_iam_role.dbt.arn
}

output "reconcile_role_arn" {
  description = "Role the lhs-reconcile CLI profile assumes (test-only: reads truth)."
  value       = aws_iam_role.reconcile.arn
}

output "athena_workgroups" {
  description = "Athena workgroup per role."
  value       = { for k, w in aws_athena_workgroup.lhs : k => w.name }
}

output "glue_databases" {
  description = "Glue databases for dbt (with _dev twins) and truth."
  value       = concat(sort(keys(local.dbt_databases)), [aws_glue_catalog_database.truth.name])
}
