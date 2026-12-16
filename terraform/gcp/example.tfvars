# Copy to terraform.tfvars (gitignored) and fill in from runbooks/gcp.md.
project_id         = "lhs-showcase-example"
owner_member       = "user:owner@example.com"
billing_account_id = "000000-000000-000000"
# true only when the project is in an organization (runbooks/gcp.md step 2)
enforce_key_policy = true
# printed by `uv run sf setup gcp-trust` in snowflake/ (phase 5 slice 2)
# snowflake_gcs = {
#   storage_service_account      = "xxxx@xxxx.iam.gserviceaccount.com"
#   notification_service_account = "xxxx@xxxx.iam.gserviceaccount.com"
# }
# phase 5 slice 3: where the alerts go (default: owner_member's address)
# alert_email = "owner@example.com"
