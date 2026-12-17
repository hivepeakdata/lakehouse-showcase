terraform {
  required_version = ">= 1.17"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 8.12"
    }
    # Zips gcp/freshness/ for the freshness function (slice 4), so `apply` alone ships the code.
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.8"
    }
  }

  # State lives in the AWS management account's state bucket, under its own key (phase 5 D1):
  # the S3 backend works whatever the provider, so there is one state store and one way to lock
  # it. The bucket name has the account id in it, so it comes from backend.hcl (gitignored):
  # terraform init -backend-config=backend.hcl
  backend "s3" {}
}

# Credentials are the owner's application-default credentials (gcloud auth application-default
# login; runbooks/gcp.md): no service account key anywhere (ADR 0009's rule, D2).
# user_project_override bills API quota to this project, which user credentials need for the
# Billing Budget API.
provider "google" {
  project               = var.project_id
  region                = var.region
  billing_project       = var.project_id
  user_project_override = true

  # GCP labels allow lowercase letters, digits, - and _ only, hence the values as they are.
  default_labels = {
    project    = "lakehouse-showcase"
    managed_by = "terraform"
    root       = "gcp"
  }
}

data "google_project" "this" {
  project_id = var.project_id
}
