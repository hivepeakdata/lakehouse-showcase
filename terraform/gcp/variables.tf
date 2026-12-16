variable "project_id" {
  description = "The GCP project, created by the owner (runbooks/gcp.md step 3)."
  type        = string
}

variable "region" {
  description = "Every regional resource (D1): Oregon, nearest us-west-2."
  type        = string
  default     = "us-west1"

  validation {
    condition     = var.region == "us-west1"
    error_message = "Phase 5 runs in us-west1 only (D1)."
  }
}

variable "owner_member" {
  description = "The owner's Google identity, as an IAM member (user:<email>). It may impersonate the read-only check identity (gcp check)."
  type        = string

  validation {
    condition     = startswith(var.owner_member, "user:")
    error_message = "owner_member is a person: user:<email>."
  }
}

variable "enforce_key_policy" {
  description = "Set iam.disableServiceAccountKeyCreation on the project (D2). Possible only when the project is in an organization (phase 5 design, As built: slice 1)."
  type        = bool
  default     = true
}

variable "billing_account_id" {
  description = "The billing account the project is linked to (runbooks/gcp.md step 4), for the budget."
  type        = string
}

variable "create_budget" {
  description = "Create the monthly budget alert here. False when the owner created it by hand (runbooks/gcp.md step 4)."
  type        = bool
  default     = true
}

variable "budget_usd" {
  description = "Monthly budget alert amount (D8): small, so a mistake shows within a day."
  type        = number
  default     = 10
}

variable "snowflake_gcs" {
  description = "Snowflake's two Google service accounts, printed by `sf setup gcp-trust` (snowflake/README.md): the storage integration's and the notification integration's. null until then."
  type = object({
    storage_service_account      = string
    notification_service_account = string
  })
  default = null

  validation {
    condition = var.snowflake_gcs == null ? true : alltrue([
      for e in values(var.snowflake_gcs) : endswith(e, ".iam.gserviceaccount.com")
    ])
    error_message = "snowflake_gcs holds service account emails (…@….iam.gserviceaccount.com)."
  }
}

variable "alert_email" {
  description = "Where D7's alerts go (an email notification channel). null: the owner_member's address."
  type        = string
  default     = null
}

variable "drill_stall_gcs" {
  description = "A drill (slice 3): true revokes Pub/Sub's write on the Avro bucket, so the Cloud Storage subscription stalls (messages stay in its backlog, none dead-lettered) and the stall alert must fire. Apply with true, wait for the email, apply with false. Never left on."
  type        = bool
  default     = false
}
