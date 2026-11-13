# Copy to terraform.tfvars (gitignored) and fill in. See docs/runbooks/aws-account-setup.md.
region                = "us-west-2"
management_account_id = "123456789012"

# Step 4
organization_id = "o-xxxxxxxxxx"
default_scp_id  = "p-xxxxxxxx"

# Step 5
identity_center_instance_arn = "arn:aws:sso:::instance/ssoins-xxxxxxxxxxxxxxxx"
identity_store_id            = "d-xxxxxxxxxx"

# Step 6
admins_group_id          = "00000000-0000-0000-0000-000000000000"
user_id                  = "00000000-0000-0000-0000-000000000000"
admin_permission_set_arn = "arn:aws:sso:::permissionSet/ssoins-xxxxxxxxxxxxxxxx/ps-xxxxxxxxxxxxxxxx"

# Emails Terraform needs
member_account_email = "aws+showcase@example.com"
budget_alert_email   = "billing@example.com"
