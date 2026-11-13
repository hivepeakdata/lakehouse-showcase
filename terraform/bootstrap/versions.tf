terraform {
  required_version = ">= 1.17"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.73"
    }
  }

  # The first apply ran on local state; this root then moved its own state into the bucket it
  # created. The bucket name has the account id in it, so it comes from backend.hcl (gitignored):
  # terraform init -backend-config=backend.hcl
  backend "s3" {}
}

provider "aws" {
  region              = var.region
  profile             = "lhs-mgmt-admin"
  allowed_account_ids = [var.management_account_id]

  default_tags {
    tags = {
      project    = "lakehouse-showcase"
      managed_by = "terraform"
      root       = "bootstrap"
    }
  }
}
