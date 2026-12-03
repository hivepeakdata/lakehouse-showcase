# Orchestration (docs/airflow-design.md; ADRs 0021-0023): the lhs-airflow execution role, the
# workflow log group, the ECS cluster and execution role, and the failure-event log. The pipeline's
# task definitions are in pipeline.tf, its workflows and alerts in workflows.tf. The slice 1 gate
# (airflow/gate) was removed in slice 3; its templates stay for the record.

locals {
  airflow_log_group = "/lhs/airflow"
  ecs_cluster       = "lhs"
  ops_airflow       = "airflow" # prefix in the ops bucket for run markers (D4)

  # Cloud Control (awscc) has no default_tags.
  awscc_tags = {
    project    = "lakehouse-showcase"
    managed_by = "terraform"
    root       = "lakehouse"
  }

  # Glue jobs lhs-airflow may start and watch (D3), and the streaming job (lhs_stream_window).
  airflow_glue_jobs = concat([for j in aws_glue_job.bronze : j.arn], [aws_glue_job.stream.arn])

  # Task definitions lhs-airflow may run: the pipeline's and the stream producer's.
  airflow_family_arns = concat(local.pipeline_family_arns, [
    "arn:aws:ecs:${var.region}:${var.showcase_account_id}:task-definition/${local.stream_producer_family}:*",
  ])
}

# --- Logs ---------------------------------------------------------------------------------------
# Terraform-owned, so `destroy` takes them (D7). Without a LoggingConfiguration, MWAA Serverless
# would write to /aws/mwaa-serverless/<workflow>/, which would outlive the stack.

resource "aws_cloudwatch_log_group" "airflow" {
  name              = local.airflow_log_group
  retention_in_days = 14
}

# --- lhs-airflow: the workflows' execution role (D3) ---------------------------------------------
# Orchestrates only: writes its logs, starts and watches the ECS tasks and Glue jobs, passes the
# task roles to ECS, reads and writes run markers under ops/airflow/. No data bucket, catalog or
# Athena access.

data "aws_iam_policy_document" "airflow_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["airflow-serverless.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [var.showcase_account_id]
    }

    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values   = ["arn:aws:airflow-serverless:${var.region}:${var.showcase_account_id}:workflow/*"]
    }
  }
}

resource "aws_iam_role" "airflow" {
  name               = "lhs-airflow"
  description        = "MWAA Serverless execution role: orchestrates ECS tasks and Glue jobs, no data access (ADR 0022)"
  assume_role_policy = data.aws_iam_policy_document.airflow_trust.json
}

data "aws_iam_policy_document" "airflow" {
  statement {
    sid    = "WriteWorkflowLogs"
    effect = "Allow"
    actions = [
      "logs:CreateLogStream",
      "logs:PutLogEvents",
      "logs:DescribeLogStreams",
      "logs:GetLogEvents",
    ]
    resources = [
      aws_cloudwatch_log_group.airflow.arn,
      "${aws_cloudwatch_log_group.airflow.arn}:log-stream:*",
    ]
  }

  # The workflow definitions and code packages, which the service snapshots on create and update.
  statement {
    sid       = "ListWorkflowBucket"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.zone["airflow"].arn]
  }

  statement {
    sid       = "ReadWorkflowObjects"
    effect    = "Allow"
    actions   = ["s3:GetObject", "s3:GetObjectVersion"]
    resources = ["${aws_s3_bucket.zone["airflow"].arn}/*"]
  }

  # Run markers (D4): ops/airflow/ only, nothing else in ops.
  statement {
    sid       = "ListRunMarkers"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.zone["ops"].arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = [local.ops_airflow, "${local.ops_airflow}/*"]
    }
  }

  statement {
    sid       = "ReadWriteRunMarkers"
    effect    = "Allow"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.zone["ops"].arn}/${local.ops_airflow}/*"]
  }

  # No cloudwatch:PutMetricData: Serverless Python tasks can't reach the metrics endpoint (slice 1
  # finding). Metrics come from the workflow log group through metric filters (below).

  # EcsRunTaskOperator: run_task, describe_tasks (waiter), list_tasks (reattach), stop_task (on
  # kill), get_log_events (the task's last log lines). Checked in provider 9.38's source.
  statement {
    sid       = "RunTasks"
    effect    = "Allow"
    actions   = ["ecs:RunTask"]
    resources = local.airflow_family_arns

    condition {
      test     = "ArnEquals"
      variable = "ecs:cluster"
      values   = [aws_ecs_cluster.lhs.arn]
    }
  }

  statement {
    sid       = "WatchTasks"
    effect    = "Allow"
    actions   = ["ecs:DescribeTasks", "ecs:StopTask"]
    resources = ["arn:aws:ecs:${var.region}:${var.showcase_account_id}:task/${local.ecs_cluster}/*"]
  }

  # ListTasks takes no task ARN; the cluster condition scopes it.
  statement {
    sid       = "ListTasks"
    effect    = "Allow"
    actions   = ["ecs:ListTasks"]
    resources = ["*"]

    condition {
      test     = "ArnEquals"
      variable = "ecs:cluster"
      values   = [aws_ecs_cluster.lhs.arn]
    }
  }

  statement {
    sid     = "PassTaskRoles"
    effect  = "Allow"
    actions = ["iam:PassRole"]
    resources = concat(
      [aws_iam_role.ecs_execution.arn, aws_iam_role.stream_producer.arn],
      [for s in local.pipeline_steps : s.task_role.arn],
    )

    condition {
      test     = "StringEquals"
      variable = "iam:PassedToService"
      values   = ["ecs-tasks.amazonaws.com"]
    }
  }

  statement {
    sid     = "ReadTaskLogs"
    effect  = "Allow"
    actions = ["logs:GetLogEvents"]
    resources = concat(
      [for g in aws_cloudwatch_log_group.pipeline : "${g.arn}:log-stream:*"],
      ["${aws_cloudwatch_log_group.stream_producer.arn}:log-stream:*"],
    )
  }

  # GlueJobOperator: get_job (MWAA Serverless's build checks the job exists before starting it,
  # unlike the public provider 9.38 source; slice 1 finding), start_job_run, get_job_run
  # (polling), get_job_runs (resuming on retry), batch_stop_job_run (on kill). No UpdateJob.
  statement {
    sid    = "RunGlueJobs"
    effect = "Allow"
    actions = [
      "glue:GetJob",
      "glue:StartJobRun",
      "glue:GetJobRun",
      "glue:GetJobRuns",
      "glue:BatchStopJobRun",
    ]
    resources = local.airflow_glue_jobs
  }
}

resource "aws_iam_role_policy" "airflow" {
  name   = "airflow"
  role   = aws_iam_role.airflow.id
  policy = data.aws_iam_policy_document.airflow.json
}

# --- ECS ----------------------------------------------------------------------------------------

resource "aws_ecs_cluster" "lhs" {
  name = local.ecs_cluster

  # Container Insights bills per metric; the task logs are enough here.
  setting {
    name  = "containerInsights"
    value = "disabled"
  }
}

data "aws_iam_policy_document" "ecs_tasks_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [var.showcase_account_id]
    }
  }
}

# The task execution role (D3): ECS's own credentials for starting a task (image pull, log
# writes), separate from the task role the container runs as.
resource "aws_iam_role" "ecs_execution" {
  name               = "lhs-ecs-execution"
  description        = "ECS task execution: pull images, write task logs"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_trust.json
}

data "aws_iam_policy_document" "ecs_execution" {
  statement {
    sid     = "WriteTaskLogs"
    effect  = "Allow"
    actions = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = concat(
      [for g in aws_cloudwatch_log_group.pipeline : "${g.arn}:log-stream:*"],
      ["${aws_cloudwatch_log_group.stream_producer.arn}:log-stream:*"],
    )
  }

  # GetAuthorizationToken is account-wide (it takes no resource); the pulls name the repository.
  statement {
    sid       = "EcrAuth"
    effect    = "Allow"
    actions   = ["ecr:GetAuthorizationToken"]
    resources = ["*"]
  }

  statement {
    sid    = "PullPipelineImage"
    effect = "Allow"
    actions = [
      "ecr:BatchCheckLayerAvailability",
      "ecr:BatchGetImage",
      "ecr:GetDownloadUrlForLayer",
    ]
    resources = [aws_ecr_repository.pipeline.arn]
  }
}

resource "aws_iam_role_policy" "ecs_execution" {
  name   = "ecs-execution"
  role   = aws_iam_role.ecs_execution.id
  policy = data.aws_iam_policy_document.ecs_execution.json
}

# --- Failure events (D7) ------------------------------------------------------------------------
# Every failure, retry and timeout event, to a log group: the raw record (dropped ticks included).
# The alert email is a narrower rule in workflows.tf. EventBridge's CloudWatch Logs target wants a
# group under /aws/events/.

resource "aws_cloudwatch_log_group" "airflow_events" {
  name              = "/aws/events/lhs-airflow"
  retention_in_days = 14
}

resource "aws_cloudwatch_event_rule" "airflow_failures" {
  name        = "lhs-airflow-failures"
  description = "MWAA Serverless run and task failures, retries and timeouts"

  event_pattern = jsonencode({
    source = ["aws.airflow-serverless"]
    detail-type = [
      "MWAA Serverless Workflow Run Failed",
      "MWAA Serverless Workflow Run Timeout",
      "MWAA Serverless Task Failed",
      "MWAA Serverless Task Up For Retry",
      "MWAA Serverless Task Timeout",
    ]
  })
}

resource "aws_cloudwatch_event_target" "airflow_failures_log" {
  rule = aws_cloudwatch_event_rule.airflow_failures.name
  arn  = aws_cloudwatch_log_group.airflow_events.arn
}

# EventBridge writes to the group through a CloudWatch Logs resource policy, not a role.
data "aws_iam_policy_document" "airflow_events_log" {
  statement {
    effect    = "Allow"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.airflow_events.arn}:*"]

    principals {
      type        = "Service"
      identifiers = ["events.amazonaws.com", "delivery.logs.amazonaws.com"]
    }

    condition {
      test     = "ArnEquals"
      variable = "aws:SourceArn"
      values   = [aws_cloudwatch_event_rule.airflow_failures.arn]
    }
  }
}

resource "aws_cloudwatch_log_resource_policy" "airflow_events" {
  policy_name     = "lhs-airflow-events"
  policy_document = data.aws_iam_policy_document.airflow_events_log.json
}
