# Cost allocation tags (phase 3, slice 1; design doc D7). Every root's default_tags put
# `project` and `root` on every resource; activating them as cost allocation tags lets Cost
# Explorer group the bill by them. In an organization only the management account can activate
# tags, and the activation covers the member accounts' costs too, so it lives here. Tags only
# apply to costs from the day they are activated, which is why slice 1 does this and slice 5
# reads it.
#
# Cost Explorer is served from us-east-1; the provider routes the `ce` client there whatever
# var.region is, as it does for Budgets (budget.tf). A tag key can only be activated once it has
# appeared on a resource (`aws ce list-cost-allocation-tags` shows both, inactive).
#
# Deleting this resource deactivates the tag. `org` is never destroyed (ADR 0012).
resource "aws_ce_cost_allocation_tag" "this" {
  for_each = toset(["project", "root"])

  tag_key = each.key
  status  = "Active"
}
