# Copy to terraform.tfvars (gitignored) and fill in. See docs/runbooks/aws-account-setup.md, step 8.
region              = "us-west-2"
showcase_account_id = "123456789012"
# pipeline_image_digest is written to image.auto.tfvars by scripts/image_push.sh; don't set it here.
