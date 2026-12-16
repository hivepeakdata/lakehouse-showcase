# The APIs phase 5 uses. serviceusage, cloudresourcemanager and billingbudgets are enabled by
# the owner first (runbooks/gcp.md step 6), since Terraform needs them to enable the rest; they
# are listed here too so a destroy doesn't depend on them staying on.
locals {
  services = toset([
    "bigquery.googleapis.com",
    "billingbudgets.googleapis.com",
    "cloudresourcemanager.googleapis.com",
    "iam.googleapis.com",
    "iamcredentials.googleapis.com", # impersonating lhs-check (gcp check)
    "orgpolicy.googleapis.com",
    "pubsub.googleapis.com",
    "serviceusage.googleapis.com",
    "storage.googleapis.com", # slice 2: the Avro files
  ])
}

resource "google_project_service" "this" {
  for_each = local.services
  service  = each.value

  # Turning an API off on destroy would break a later apply that expects it, and costs nothing
  # to leave on.
  disable_on_destroy = false
}

# D2's guard: no service account key can be created in this project. Settable only on a project
# inside an organization (As built: slice 1); enforce_key_policy says which.
resource "google_org_policy_policy" "no_sa_keys" {
  count  = var.enforce_key_policy ? 1 : 0
  name   = "projects/${var.project_id}/policies/iam.disableServiceAccountKeyCreation"
  parent = "projects/${var.project_id}"

  spec {
    rules {
      enforce = "TRUE"
    }
  }

  depends_on = [google_project_service.this]
}

# Slice 3's alerts (D7). Its own resource, not one more entry in the set above: a new instance of
# google_project_service.this would defer every data source that depends on the set to apply
# time, and the plan would replace grants that haven't changed.
resource "google_project_service" "monitoring" {
  service            = "monitoring.googleapis.com"
  disable_on_destroy = false
}
