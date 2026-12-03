variable "region" {
  type        = string
  description = "AWS region. Always us-west-2 (design doc D5); the member account's SCP enforces it."
}

variable "showcase_account_id" {
  type        = string
  description = "12-digit id of the lakehouse-showcase member account (runbook step 8)."
}

variable "pipeline_image_digest" {
  type        = string
  default     = null
  description = "Digest (sha256:...) of the pipeline image in lhs-pipeline that the ECS task definitions pin. Written to image.auto.tfvars by scripts/image_push.sh; while null, no task definitions exist (the first apply of a rebuild creates the repository to push to)."

  validation {
    condition     = var.pipeline_image_digest == null || can(regex("^sha256:[0-9a-f]{64}$", var.pipeline_image_digest))
    error_message = "pipeline_image_digest must be sha256:<64 hex digits>."
  }
}

variable "alert_email" {
  type        = string
  description = "Address the pipeline alerts (lhs-pipeline-alerts) are emailed to; confirm the subscription email once. Kept in terraform.tfvars, never in git."
}

variable "daily_schedule" {
  type        = string
  default     = null
  description = "Cron schedule of lhs_daily (UTC), e.g. \"0 */4 * * *\" for the showcase; null leaves it manual only (and the freshness alarm silent)."

  validation {
    condition     = var.daily_schedule == null || length(split(" ", var.daily_schedule)) == 5
    error_message = "daily_schedule must be a five-field cron expression (not rate()), or null."
  }
}

variable "streaming_enabled" {
  type        = bool
  default     = false
  description = "Opens a streaming window (ADR 0029): MSK Serverless, the Glue VPC connection, interface endpoints and the 8-hour guard, about $1.50 an hour. Set true in terraform.tfvars to open, false to close; each is an apply."
}
