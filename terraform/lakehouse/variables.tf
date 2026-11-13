variable "region" {
  type        = string
  description = "AWS region. Always us-west-2 (design doc D5); the member account's SCP enforces it."
}

variable "showcase_account_id" {
  type        = string
  description = "12-digit id of the lakehouse-showcase member account (runbook step 8)."
}
