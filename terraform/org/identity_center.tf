# IAM Identity Center: the runbook made the `admins` group and the AdministratorAccess permission
# set (Part 1, step 6); they are adopted here. Terraform adds ReadOnlyAccess and assigns both
# permission sets to `admins` on both accounts.
#
# The user (var.user_id) is deliberately not a resource: managing it would put the owner's name
# and email in Terraform code or state for no gain. Access comes from the group, so nothing
# here needs the user.

import {
  to = aws_identitystore_group.admins
  id = "${var.identity_store_id}/${var.admins_group_id}"
}

resource "aws_identitystore_group" "admins" {
  identity_store_id = var.identity_store_id
  display_name      = "admins"
  description       = "administrators"
}

import {
  to = aws_ssoadmin_permission_set.admin
  id = "${var.admin_permission_set_arn},${var.identity_center_instance_arn}"
}

resource "aws_ssoadmin_permission_set" "admin" {
  instance_arn     = var.identity_center_instance_arn
  name             = "AdministratorAccess"
  session_duration = "PT8H"
}

import {
  to = aws_ssoadmin_managed_policy_attachment.admin
  id = "arn:aws:iam::aws:policy/AdministratorAccess,${var.admin_permission_set_arn},${var.identity_center_instance_arn}"
}

resource "aws_ssoadmin_managed_policy_attachment" "admin" {
  instance_arn       = var.identity_center_instance_arn
  permission_set_arn = aws_ssoadmin_permission_set.admin.arn
  managed_policy_arn = "arn:aws:iam::aws:policy/AdministratorAccess"
}

resource "aws_ssoadmin_permission_set" "readonly" {
  instance_arn     = var.identity_center_instance_arn
  name             = "ReadOnlyAccess"
  description      = "Look around without the risk of changing anything"
  session_duration = "PT8H"
}

resource "aws_ssoadmin_managed_policy_attachment" "readonly" {
  instance_arn       = var.identity_center_instance_arn
  permission_set_arn = aws_ssoadmin_permission_set.readonly.arn
  managed_policy_arn = "arn:aws:iam::aws:policy/ReadOnlyAccess"
}

locals {
  accounts = {
    management = var.management_account_id
    showcase   = aws_organizations_account.showcase.id
  }

  permission_sets = {
    admin    = aws_ssoadmin_permission_set.admin.arn
    readonly = aws_ssoadmin_permission_set.readonly.arn
  }

  assignments = {
    for pair in setproduct(keys(local.accounts), keys(local.permission_sets)) :
    "${pair[0]}-${pair[1]}" => {
      account        = local.accounts[pair[0]]
      permission_set = local.permission_sets[pair[1]]
    }
  }
}

# The runbook assigned AdministratorAccess on the management account; adopt that one.
import {
  to = aws_ssoadmin_account_assignment.admins["management-admin"]
  id = join(",", [
    var.admins_group_id,
    "GROUP",
    var.management_account_id,
    "AWS_ACCOUNT",
    var.admin_permission_set_arn,
    var.identity_center_instance_arn,
  ])
}

resource "aws_ssoadmin_account_assignment" "admins" {
  for_each = local.assignments

  instance_arn       = var.identity_center_instance_arn
  permission_set_arn = each.value.permission_set
  principal_id       = aws_identitystore_group.admins.group_id
  principal_type     = "GROUP"
  target_id          = each.value.account
  target_type        = "AWS_ACCOUNT"
}
