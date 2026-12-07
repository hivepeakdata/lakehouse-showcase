# The pipeline's workflows and their alerting (docs/airflow-design.md D4-D8, slice 3; ADRs
# 0021-0023): lhs_daily, lhs_backfill and lhs_stream_window (streaming slice 4) on MWAA
# Serverless, rendered from airflow/workflows and run with the airflow/src code package; failure
# events and a freshness alarm to SNS email.

locals {
  airflow_dir = "${local.repo}/airflow"

  # The task size of the simulator backfill, which builds the whole history in one process
  # (scale 0.1 to 2026-11-11: about 300 s of CPU and 380 MB on the laptop). An override at run
  # time; the day tasks keep the task definitions' 0.5 vCPU / 1 GB (As built: slice 3).
  backfill_task = { cpu = "2048", memory = "4096" }

  # Template variables of the workflows; airflow/tests renders the templates with the same keys.
  workflow_vars = {
    ops_bucket          = local.bucket_names["ops"]
    ops_prefix          = local.ops_airflow
    cluster             = aws_ecs_cluster.lhs.name
    container           = local.pipeline_container
    family_sim          = local.pipeline_steps.sim.family
    family_dbt          = local.pipeline_steps.dbt.family
    family_reconcile    = local.pipeline_steps.reconcile.family
    log_group_sim       = aws_cloudwatch_log_group.pipeline["sim"].name
    log_group_dbt       = aws_cloudwatch_log_group.pipeline["dbt"].name
    log_group_reconcile = aws_cloudwatch_log_group.pipeline["reconcile"].name
    job_day             = aws_glue_job.bronze["day"].name
    job_backfill        = aws_glue_job.bronze["backfill"].name
    job_maintenance     = aws_glue_job.bronze["maintenance"].name
    subnets             = jsonencode([for s in aws_subnet.public : s.id])
    security_groups     = jsonencode([aws_security_group.ecs_tasks.id])
    region              = var.region
    backfill_cpu        = local.backfill_task.cpu
    backfill_memory     = local.backfill_task.memory
    # lhs_stream_window: names, so the workflow exists between windows (it runs only inside one).
    job_stream                = aws_glue_job.stream.name
    family_stream_producer    = local.stream_producer_family
    log_group_stream_producer = aws_cloudwatch_log_group.stream_producer.name
    stream_security_groups    = jsonencode([aws_security_group.stream_producer.id])
    # null (manual only) until the owner starts the showcase week; jsonencode gives YAML null
    # or a quoted cron string.
    schedule = jsonencode(var.daily_schedule)
  }

  workflows = toset(["lhs_daily", "lhs_backfill", "lhs_stream_window"])

  workflow_descriptions = {
    lhs_daily         = "The next landing day, simulator to reconciliation (ADR 0023)"
    lhs_backfill      = "Rebuild every layer from a fresh simulator history (manual)"
    lhs_stream_window = "Replay landing days through Kafka and Glue streaming, then stream check (manual, inside a window)"
  }

  workflow_yaml = {
    for w in local.workflows :
    w => templatefile("${local.airflow_dir}/workflows/${w}.yaml.tftpl", local.workflow_vars)
  }
}

# --- Code package and definitions ----------------------------------------------------------------
# Content-hashed keys, as the gate's (slice 1): Serverless snapshots both on create and update, so
# a new key is what updates a workflow, and unchanged files leave `plan` empty.

data "archive_file" "airflow_code" {
  type        = "zip"
  source_dir  = "${local.airflow_dir}/src"
  output_path = "${path.module}/.build/lhs_airflow.zip"
  excludes    = ["**/__pycache__/**", "**/*.pyc", "**/.DS_Store"]
}

resource "aws_s3_object" "airflow_code" {
  bucket = aws_s3_bucket.zone["airflow"].id
  key    = "code/lhs_airflow-${data.archive_file.airflow_code.output_md5}.zip"
  source = data.archive_file.airflow_code.output_path
  etag   = data.archive_file.airflow_code.output_md5
}

resource "aws_s3_object" "workflow" {
  for_each = local.workflows

  bucket       = aws_s3_bucket.zone["airflow"].id
  key          = "workflows/${each.key}-${md5(local.workflow_yaml[each.key])}.yaml"
  content      = local.workflow_yaml[each.key]
  content_type = "application/yaml"
}

resource "awscc_mwaaserverless_workflow" "pipeline" {
  for_each = local.workflows

  name        = each.key
  description = local.workflow_descriptions[each.key]
  role_arn    = aws_iam_role.airflow.arn

  definition_s3_location = {
    bucket     = aws_s3_object.workflow[each.key].bucket
    object_key = aws_s3_object.workflow[each.key].key
  }

  code = {
    s3_location = {
      bucket     = aws_s3_object.airflow_code.bucket
      object_key = aws_s3_object.airflow_code.key
    }
  }

  logging_configuration = {
    log_group_name = aws_cloudwatch_log_group.airflow.name
  }

  # The service derives the mode from the YAML's schedule on create, but on update Cloud Control
  # resends the stored mode: scheduled -> null failed with "Schedule expression is required when
  # trigger mode is scheduled" (As built: slice 3). So it follows the schedule explicitly.
  trigger_mode = each.key == "lhs_daily" && var.daily_schedule != null ? "scheduled" : "manual_only"

  tags = local.awscc_tags

  depends_on = [aws_iam_role_policy.airflow]
}

# --- Alerts (D7) ---------------------------------------------------------------------------------

resource "aws_sns_topic" "alerts" {
  name = "lhs-pipeline-alerts"
  # Unencrypted: the messages carry run ids and task names, no data, and EventBridge can't
  # publish to a topic encrypted with the AWS-managed key.
}

resource "aws_sns_topic_subscription" "alerts_email" {
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email # the owner confirms the subscription email once
}

data "aws_iam_policy_document" "alerts_topic" {
  statement {
    sid       = "FailureEvents"
    effect    = "Allow"
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alerts.arn]

    principals {
      type        = "Service"
      identifiers = ["events.amazonaws.com"]
    }

    condition {
      test     = "ArnEquals"
      variable = "aws:SourceArn"
      values   = [aws_cloudwatch_event_rule.airflow_alerts.arn]
    }
  }

  statement {
    sid       = "FreshnessAlarm"
    effect    = "Allow"
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alerts.arn]

    principals {
      type        = "Service"
      identifiers = ["cloudwatch.amazonaws.com"]
    }

    condition {
      test     = "ArnEquals"
      variable = "aws:SourceArn"
      values   = [aws_cloudwatch_metric_alarm.freshness.arn]
    }
  }
}

resource "aws_sns_topic_policy" "alerts" {
  arn    = aws_sns_topic.alerts.arn
  policy = data.aws_iam_policy_document.alerts_topic.json
}

# One email per failure: `Task Failed` only, which names the workflow, run and task. Its run's
# `Workflow Run Failed` would be a second email for the same failure, and each schedule tick
# dropped by max_active_runs emits `Workflow Run Failed` with a null run id (slice 1), so run
# events stay out of the emails. A task timeout arrives as `Task Failed` too. Retries are not
# failures: they go to the lhs-airflow-failures log target only, the hiccup log's raw material.
# A run that fails without a failed task is caught by the freshness alarm.
resource "aws_cloudwatch_event_rule" "airflow_alerts" {
  name        = "lhs-airflow-alerts"
  description = "Failed tasks of the lhs workflows, to the alert email"

  event_pattern = jsonencode({
    source      = ["aws.airflow-serverless"]
    detail-type = ["MWAA Serverless Task Failed"]
    detail = {
      workflowId = [for w in local.workflows : { prefix = "${w}-" }]
    }
  })
}

resource "aws_cloudwatch_event_target" "airflow_alerts_sns" {
  rule = aws_cloudwatch_event_rule.airflow_alerts.name
  arn  = aws_sns_topic.alerts.arn

  input_transformer {
    input_paths = {
      task     = "$.detail.taskId"
      workflow = "$.detail.workflowId"
      run      = "$.detail.workflowRunId"
      time     = "$.time"
    }
    input_template = "\"lhs pipeline: task <task> failed (all attempts) in workflow <workflow>, run <run>, at <time>. Logs: /lhs/airflow and /lhs/ecs/* in us-west-2. What happens next depends on the task (docs/airflow-design.md D4, D8): in lhs_daily, for a task up to and including mark_done, no done/ marker was written and the next scheduled run retries the same day; dbt_maintain or bronze_maintenance run after mark_done, so the day is done and the next one proceeds; in lhs_backfill, backfill-running stays set and lhs_daily skips until a backfill succeeds.\""
  }
}

# Freshness (D7): mark_done and finish_backfill log `lhs_day_done day=<D>` (airflow/src/
# lhs_airflow/tasks.py, DONE_EVENT); this filter counts the lines, and the alarm fires when no
# day has completed for 30 hours. Missing data breaches: a stopped schedule writes nothing.
resource "aws_cloudwatch_log_metric_filter" "days_done" {
  name           = "lhs-days-done"
  log_group_name = aws_cloudwatch_log_group.airflow.name
  pattern        = "{ $.event = \"lhs_day_done *\" }"

  metric_transformation {
    namespace = "lhs/pipeline"
    name      = "DaysDone"
    value     = "1"
    unit      = "Count"
  }
}

resource "aws_cloudwatch_metric_alarm" "freshness" {
  alarm_name        = "lhs-pipeline-freshness"
  alarm_description = "No landing day has completed the chain (done/ marker) for 30 hours. See docs/airflow-design.md D7."

  namespace           = "lhs/pipeline"
  metric_name         = "DaysDone"
  statistic           = "Sum"
  period              = 3600
  evaluation_periods  = 30
  datapoints_to_alarm = 30
  comparison_operator = "LessThanThreshold"
  threshold           = 1
  treat_missing_data  = "breaching"

  # Notify only while lhs_daily is scheduled: an unscheduled pipeline is stale on purpose.
  actions_enabled = var.daily_schedule != null
  alarm_actions   = [aws_sns_topic.alerts.arn]
  ok_actions      = [aws_sns_topic.alerts.arn]
}
