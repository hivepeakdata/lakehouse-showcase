# Copy to backend.hcl (gitignored; the bucket name contains the account id) and use with
#   terraform init -backend-config=backend.hcl
bucket       = "lhs-123456789012-tfstate"
key          = "bootstrap/terraform.tfstate"
region       = "us-west-2"
profile      = "lhs-mgmt-admin"
use_lockfile = true
encrypt      = true
