output "state_bucket" {
  description = "Name of the state bucket; goes in every root's backend.hcl."
  value       = aws_s3_bucket.tfstate.id
}
