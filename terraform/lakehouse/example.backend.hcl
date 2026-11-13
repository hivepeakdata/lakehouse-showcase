# Copy to backend.hcl (gitignored; the bucket name contains the management account id) and use
#   terraform init -backend-config=backend.hcl
bucket       = "lhs-123456789012-tfstate"
key          = "lakehouse/terraform.tfstate"
region       = "us-west-2"
profile      = "lhs-mgmt-admin"
use_lockfile = true
encrypt      = true
