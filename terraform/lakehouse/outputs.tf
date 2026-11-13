output "bucket_names" {
  description = "Bucket name per zone."
  value       = local.bucket_names
}

output "simulator_writer_role_arn" {
  description = "Role the lhs-simulator CLI profile assumes (runbook step 10)."
  value       = aws_iam_role.simulator_writer.arn
}
