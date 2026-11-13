terraform {
  required_version = ">= 1.17"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.73"
    }
  }

  # State lives in the management account's bucket (ADR 0009, 0012), so destroying this root
  # can never touch its own state. The bucket name has the management account id in it, so it
  # comes from backend.hcl (gitignored): terraform init -backend-config=backend.hcl
  backend "s3" {}
}

# The backend uses the management profile (set in backend.hcl); the provider uses the member
# account's admin profile.
provider "aws" {
  region              = var.region
  profile             = "lhs-showcase-admin"
  allowed_account_ids = [var.showcase_account_id]

  default_tags {
    tags = {
      project    = "lakehouse-showcase"
      managed_by = "terraform"
      root       = "lakehouse"
    }
  }
}
