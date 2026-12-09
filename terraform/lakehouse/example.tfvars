# Copy to terraform.tfvars (gitignored) and fill in. See docs/runbooks/aws-account-setup.md, step 8.
region              = "us-west-2"
showcase_account_id = "123456789012"
# pipeline_image_digest is written to image.auto.tfvars by scripts/image_push.sh; don't set it here.
alert_email = "alerts@example.com" # pipeline alerts (SNS email); confirm the subscription email
# daily_schedule = "0 */4 * * *"   # lhs_daily's schedule for the showcase week; unset = manual only
# streaming_enabled = true          # opens a streaming window (~$1.50/h); false (default) closes it
# snowflake_trust = {                 # phase 4 slice 5: printed by `sf setup` (snowflake/README.md)
#   iam_user_arns = ["arn:aws:iam::000000000000:user/abc1-s-example"]
#   external_ids  = ["EXAMPLE_SFCRole=1_abc", "lhs_snowflake_example"]
# }
