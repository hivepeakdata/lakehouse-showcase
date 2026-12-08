# The agent (docs/phase4-design.md, D3-D5; ADRs 0044-0045): lhs-agent is the most restricted
# reader in the account. The owner's SSO admin session assumes it (CLI profile lhs-agent) to run
# the agent's MCP server and the evaluation harness on the laptop; nothing runs in AWS between
# questions. It reads lhs_gold (masked, ADR 0038) and nothing else: not silver, not lhs_stream,
# not lhs_gold_pii, not truth, no _dev twins. It writes only its own Athena results, so a
# CREATE TABLE AS fails in IAM. It may call two named Claude models, each only through its US profile.

locals {
  agent_db     = "lhs_gold"
  agent_prefix = "warehouse/${local.agent_db}" # "/" after it below keeps lhs_gold_pii and _dev out

  # D3 and D7 (slice 3, AWS docs read 2026-12-08): no current Claude model is served in-Region
  # in us-west-2; each is reached through its US geographic inference profile, which routes to
  # the destination Regions below. Bedrock authorizes the profile in the source Region and the
  # foundation model in every destination Region.
  # The agent's model is the first one. Sonnet 4.6 since 2026-12-08: AWS declined this account
  # any quota for Opus 5.5 (and every Claude model from Opus 4.7 on). Opus 5.5 stays granted so
  # moving back when AWS allows it is a change to agent/ only. The org SCP names the same profiles.
  agent_model_ids           = ["anthropic.claude-sonnet-4-6", "anthropic.claude-opus-5-5"]
  agent_inference_profile   = "us.${local.agent_model_ids[0]}"
  agent_profile_arns        = [for m in local.agent_model_ids : "arn:aws:bedrock:${var.region}:${var.showcase_account_id}:inference-profile/us.${m}"]
  agent_destination_regions = ["us-east-1", "us-east-2", "us-west-2"]
}

resource "aws_iam_role" "agent" {
  name               = "lhs-agent"
  description        = "The agent's tools and model calls: read masked lhs_gold through Athena, invoke two named Claude models on Bedrock through their US profiles (ADRs 0044-0045)"
  assume_role_policy = data.aws_iam_policy_document.sso_admin_trust.json
}

data "aws_iam_policy_document" "agent" {
  statement {
    sid       = "RunQueriesInOwnWorkgroup"
    effect    = "Allow"
    actions   = local.athena_query_actions
    resources = [aws_athena_workgroup.lhs["agent"].arn]
  }

  # describe_table and list_tables read Glue directly; Athena reads the same definitions when it
  # plans a query. No GetDatabases: the agent has one database and doesn't list the others.
  statement {
    sid     = "ReadGoldCatalog"
    effect  = "Allow"
    actions = ["glue:GetDatabase", "glue:GetTable", "glue:GetTables"]
    resources = [
      local.glue_catalog_arn,
      aws_glue_catalog_database.dbt[local.agent_db].arn,
      "${local.glue_table_arn}/${local.agent_db}/*",
    ]
  }

  # Athena looks up the region of every bucket a query touches.
  statement {
    sid       = "BucketLocations"
    effect    = "Allow"
    actions   = ["s3:GetBucketLocation", "s3:ListBucketMultipartUploads"]
    resources = [aws_s3_bucket.zone["lakehouse"].arn, aws_s3_bucket.zone["ops"].arn]
  }

  statement {
    sid       = "ListGold"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.zone["lakehouse"].arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["${local.agent_prefix}/", "${local.agent_prefix}/*"]
    }
  }

  statement {
    sid       = "ReadGoldFiles"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.zone["lakehouse"].arn}/${local.agent_prefix}/*"]
  }

  statement {
    sid       = "ListOwnAthenaResults"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.zone["ops"].arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["${local.athena_results_prefix}/agent", "${local.athena_results_prefix}/agent/*"]
    }
  }

  statement {
    sid       = "ReadWriteOwnAthenaResults"
    effect    = "Allow"
    actions   = local.athena_results_object_actions
    resources = ["${aws_s3_bucket.zone["ops"].arn}/${local.athena_results_prefix}/agent/*"]
  }

  # D3: the US geographic profiles in the source Region, and their foundation models in each
  # Region they may route to, only when reached through one of those profiles. No other model,
  # no other profile, and no direct InvokeModel on a foundation model.
  statement {
    sid       = "InvokeThroughUsProfiles"
    effect    = "Allow"
    actions   = ["bedrock:InvokeModel", "bedrock:InvokeModelWithResponseStream"]
    resources = local.agent_profile_arns
  }

  statement {
    sid     = "InvokeInDestinationRegions"
    effect  = "Allow"
    actions = ["bedrock:InvokeModel", "bedrock:InvokeModelWithResponseStream"]
    resources = [
      for pair in setproduct(local.agent_destination_regions, local.agent_model_ids) :
      "arn:aws:bedrock:${pair[0]}::foundation-model/${pair[1]}"
    ]

    condition {
      test     = "StringEquals"
      variable = "bedrock:InferenceProfileArn"
      values   = local.agent_profile_arns
    }
  }

  # ADR 0038's engine denies, so no later Allow can open raw PII: silver's PII tables (and
  # dbt-athena's scratch copies of them) and lhs_gold_pii (and its _dev twin).
  statement {
    sid       = "DenyRawPiiCatalog"
    effect    = "Deny"
    actions   = ["glue:*"]
    resources = local.engine_pii_denied_tables
  }

  statement {
    sid       = "DenyRawPiiFiles"
    effect    = "Deny"
    actions   = ["s3:GetObject"]
    resources = local.engine_pii_denied_objects
  }

  # Truth is the evaluation's answer key (D6): denied outright, catalog and bucket, as are the
  # reconcile copies of it (ADR 0024).
  statement {
    sid     = "DenyTruthCatalog"
    effect  = "Deny"
    actions = ["glue:*"]
    resources = concat(
      [aws_glue_catalog_database.truth.arn, "${local.glue_table_arn}/${local.truth_db}/*"],
      [for db in aws_glue_catalog_database.truth_copies : db.arn],
      [for db in keys(local.truth_copies_dbs) : "${local.glue_table_arn}/${db}/*"],
    )
  }

  statement {
    sid       = "DenyTruthFiles"
    effect    = "Deny"
    actions   = ["s3:GetObject", "s3:ListBucket"]
    resources = [aws_s3_bucket.zone["truth"].arn, "${aws_s3_bucket.zone["truth"].arn}/*"]
  }
}

resource "aws_iam_role_policy" "agent" {
  name   = "agent"
  role   = aws_iam_role.agent.id
  policy = data.aws_iam_policy_document.agent.json
}
