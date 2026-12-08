# The organization and the SCPs. The organization and AWS's default SCP were made by the runbook
# (Part 1, step 4) and are adopted here; everything else in this root is created by Terraform.

data "aws_organizations_organization" "current" {}

locals {
  root_id = data.aws_organizations_organization.current.roots[0].id
}

import {
  to = aws_organizations_organization.this
  id = var.organization_id
}

resource "aws_organizations_organization" "this" {
  feature_set          = "ALL"
  enabled_policy_types = ["SERVICE_CONTROL_POLICY"]

  # sso: already on (Identity Center). cloudtrail: needed for the organization trail.
  aws_service_access_principals = [
    "cloudtrail.amazonaws.com",
    "sso.amazonaws.com",
  ]
}

# --- AWS's default SCP: deny leaving the organization and closing accounts ---------------------
# Attached to the root by the console. Adopting it covers the design's "deny leaving the
# organization" guardrail, so there is no second copy.

data "aws_iam_policy_document" "default_scp" {
  statement {
    effect    = "Deny"
    actions   = ["organizations:LeaveOrganization", "account:CloseAccount"]
    resources = ["*"]
  }
}

import {
  to = aws_organizations_policy.default
  id = var.default_scp_id
}

resource "aws_organizations_policy" "default" {
  name        = "DenyLeaveAndCloseAccount"
  description = "Prevents member accounts from leaving the organization and self closure"
  type        = "SERVICE_CONTROL_POLICY"
  content     = data.aws_iam_policy_document.default_scp.json
}

import {
  to = aws_organizations_policy_attachment.default
  id = "${local.root_id}:${var.default_scp_id}"
}

resource "aws_organizations_policy_attachment" "default" {
  policy_id = aws_organizations_policy.default.id
  target_id = local.root_id
}

# --- The member account ---------------------------------------------------------------------

resource "aws_organizations_account" "showcase" {
  name      = "lakehouse-showcase"
  email     = var.member_account_email
  parent_id = local.root_id

  # Keep the account when the resource goes away; closing is a deliberate, manual act.
  close_on_deletion = false

  lifecycle {
    prevent_destroy = true

    # Only read at creation; changing them later forces a replacement.
    ignore_changes = [role_name, iam_user_access_to_billing]
  }
}

# --- SCPs on the member account (ADR 0009, item 5) ------------------------------------------

# Deny everything outside us-west-2, except global services that are served from us-east-1 and
# have no regional endpoint. The NotAction list follows AWS's documented region-deny example.
data "aws_iam_policy_document" "deny_other_regions" {
  statement {
    sid    = "DenyOutsideUsWest2"
    effect = "Deny"
    not_actions = [
      "a4b:*",
      "access-analyzer:*",
      "account:*",
      "acm:*",
      "aws-marketplace-management:*",
      "aws-marketplace:*",
      "aws-portal:*",
      "billing:*",
      "budgets:*",
      "ce:*",
      "cloudfront:*",
      "config:*",
      "cur:*",
      "directconnect:*",
      "ec2:DescribeRegions",
      "ec2:DescribeTransitGateways",
      "ec2:DescribeVpnGateways",
      "fms:*",
      "globalaccelerator:*",
      "health:*",
      "iam:*",
      "importexport:*",
      "kms:*",
      "networkmanager:*",
      "organizations:*",
      "pricing:*",
      "route53-recovery-cluster:*",
      "route53-recovery-control-config:*",
      "route53-recovery-readiness:*",
      "route53:*",
      "route53domains:*",
      "s3:CreateMultiRegionAccessPoint",
      "s3:DeleteMultiRegionAccessPoint",
      "s3:DescribeMultiRegionAccessPointOperation",
      "s3:GetAccountPublicAccessBlock",
      "s3:GetMultiRegionAccessPoint",
      "s3:GetMultiRegionAccessPointPolicy",
      "s3:GetMultiRegionAccessPointPolicyStatus",
      "s3:ListAllMyBuckets",
      "s3:ListMultiRegionAccessPoints",
      "s3:PutAccountPublicAccessBlock",
      "s3:PutMultiRegionAccessPointPolicy",
      "shield:*",
      "sts:*",
      "support:*",
      "trustedadvisor:*",
      "waf-regional:*",
      "waf:*",
      "wafv2:*",
      "wellarchitected:*",
    ]
    resources = ["*"]

    condition {
      test     = "StringNotEquals"
      variable = "aws:RequestedRegion"
      values   = ["us-west-2"]
    }

    # Phase 4 D3 (slice 3): Claude Opus 5.5 reaches us-west-2 only through the US geographic
    # inference profile, and Bedrock authorizes the foundation model in every Region the profile
    # may route to (us-east-1, us-east-2, us-west-2). Those evaluations carry
    # bedrock:InferenceProfileArn; nothing else does, and a missing key makes ArnNotLike true,
    # so every other request outside us-west-2 is still denied. The call itself must still be
    # made in us-west-2, where the profile lives (AWS docs, "Geographic cross-Region inference",
    # SCP requirements, read 2026-12-08).
    condition {
      test     = "ArnNotLike"
      variable = "bedrock:InferenceProfileArn"
      # The agent's profiles: Sonnet 4.6 (its model since AWS declined Opus 5.5 quota,
      # 2026-12-08) and Opus 5.5 (kept for when AWS allows it). terraform/lakehouse's agent.tf
      # grants the same two.
      values = [
        for m in ["anthropic.claude-sonnet-4-6", "anthropic.claude-opus-5-5"] :
        "arn:aws:bedrock:us-west-2:${aws_organizations_account.showcase.id}:inference-profile/us.${m}"
      ]
    }
  }
}

# The member account's root user has no password and no reason to act (runbook, step 8).
data "aws_iam_policy_document" "deny_root" {
  statement {
    sid       = "DenyRootUser"
    effect    = "Deny"
    actions   = ["*"]
    resources = ["*"]

    condition {
      test     = "StringLike"
      variable = "aws:PrincipalArn"
      values   = ["arn:aws:iam::*:root"]
    }
  }
}

locals {
  member_scps = {
    deny-other-regions = {
      description = "Deny every region except us-west-2, with the global-service exemptions"
      content     = data.aws_iam_policy_document.deny_other_regions.json
    }
    deny-root-user = {
      description = "Deny the member account's root user"
      content     = data.aws_iam_policy_document.deny_root.json
    }
  }
}

resource "aws_organizations_policy" "member" {
  for_each = local.member_scps

  name        = "lhs-${each.key}"
  description = each.value.description
  type        = "SERVICE_CONTROL_POLICY"
  content     = each.value.content

  depends_on = [aws_organizations_organization.this]
}

resource "aws_organizations_policy_attachment" "member" {
  for_each = local.member_scps

  policy_id = aws_organizations_policy.member[each.key].id
  target_id = aws_organizations_account.showcase.id
}
