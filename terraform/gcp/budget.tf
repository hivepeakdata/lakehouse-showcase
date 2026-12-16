# D8: an alert at $10 a month on this project's spend, so a mistake shows within a day. Budgets
# alert; they don't cap (G8). Needs the owner to administer the billing account
# (runbooks/gcp.md step 4).
resource "google_billing_budget" "monthly" {
  count           = var.create_budget ? 1 : 0
  billing_account = var.billing_account_id
  display_name    = "lakehouse-showcase phase 5"

  budget_filter {
    projects = ["projects/${data.google_project.this.number}"]
  }

  amount {
    specified_amount {
      units = tostring(var.budget_usd)
    }
  }

  threshold_rules {
    threshold_percent = 0.5
  }
  threshold_rules {
    threshold_percent = 0.9
  }
  threshold_rules {
    threshold_percent = 1.0
  }

  depends_on = [google_project_service.this]
}
