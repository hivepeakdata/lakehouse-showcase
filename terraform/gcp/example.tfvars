# Copy to terraform.tfvars (gitignored) and fill in from runbooks/gcp.md.
project_id         = "lhs-showcase-example"
owner_member       = "user:owner@example.com"
billing_account_id = "000000-000000-000000"
# true only when the project is in an organization (runbooks/gcp.md step 2)
enforce_key_policy = true
