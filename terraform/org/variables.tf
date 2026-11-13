variable "region" {
  type        = string
  description = "AWS region. Always us-west-2 (design doc D5); Identity Center lives here."
}

variable "management_account_id" {
  type        = string
  description = "12-digit id of the management account."
}

variable "organization_id" {
  type        = string
  description = "o-xxxxxxxxxx; the organization the runbook created, adopted by an import block."
}

variable "default_scp_id" {
  type        = string
  description = "p-xxxxxxxx; AWS's default SCP (deny leaving and closing), adopted by an import block."
}

variable "identity_center_instance_arn" {
  type        = string
  description = "arn:aws:sso:::instance/ssoins-..."
}

variable "identity_store_id" {
  type        = string
  description = "d-xxxxxxxxxx; the Identity Center directory."
}

variable "admins_group_id" {
  type        = string
  description = "Group id of `admins`, adopted by an import block."
}

variable "user_id" {
  type        = string
  description = "User id of the owner. Not managed as a resource (see identity_center.tf)."
}

variable "admin_permission_set_arn" {
  type        = string
  description = "ARN of the AdministratorAccess permission set, adopted by an import block."
}

variable "member_account_email" {
  type        = string
  sensitive   = true
  description = "Unique root email for the lakehouse-showcase member account."
}

variable "budget_alert_email" {
  type        = string
  sensitive   = true
  description = "Where budget alerts go."
}


variable "budget_limit_usd" {
  type        = number
  default     = 25
  description = "Monthly cost budget in USD (design doc, Cost)."
}
