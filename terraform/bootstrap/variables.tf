variable "region" {
  type        = string
  description = "AWS region for the state bucket. Always us-west-2 (design doc D5)."
}

variable "management_account_id" {
  type        = string
  description = "12-digit id of the management account; names the state bucket and guards the provider."
}
