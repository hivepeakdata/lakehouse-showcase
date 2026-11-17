# Orchestration (docs/airflow-design.md; ADRs 0021-0023). Slice 1, the MWAA Serverless gate:
# the lhs-airflow execution role, the workflow log group, the ECS cluster with one throwaway task
# definition, four gate workflows and an EventBridge rule for failure events. Slices 2 and 3
# replace the gate task and workflows with the real ones.

locals {
  airflow_log_group = "/lhs/airflow"
  ecs_cluster       = "lhs"
  ops_airflow       = "airflow" # prefix in the ops bucket for run markers (D4)
  gate_dir          = "${local.repo}/airflow/gate"
  gate_container    = "echo"

  # Cloud Control (awscc) has no default_tags.
  awscc_tags = {
    project    = "lakehouse-showcase"
    managed_by = "terraform"
    root       = "lakehouse"
  }

  # Glue jobs lhs-airflow may start and watch (D3).
  airflow_glue_jobs = [for j in aws_glue_job.bronze : j.arn]
}

# --- Logs ---------------------------------------------------------------------------------------
# Terraform-owned, so `destroy` takes them (D7). Without a LoggingConfiguration, MWAA Serverless
# would write to /aws/mwaa-serverless/<workflow>/, which would outlive the stack.

resource "aws_cloudwatch_log_group" "airflow" {
  name              = local.airflow_log_group
  retention_in_days = 14
}

resource "aws_cloudwatch_log_group" "ecs_gate" {
  name              = "/lhs/ecs/gate"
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
    sid     = "RunTasks"
    effect  = "Allow"
    actions = ["ecs:RunTask"]
    resources = concat(
      ["arn:aws:ecs:${var.region}:${var.showcase_account_id}:task-definition/${aws_ecs_task_definition.gate.family}:*"],
      local.pipeline_family_arns,
    )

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
      [aws_iam_role.gate_task.arn, aws_iam_role.ecs_execution.arn],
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
      ["${aws_cloudwatch_log_group.ecs_gate.arn}:log-stream:*"],
      [for g in aws_cloudwatch_log_group.pipeline : "${g.arn}:log-stream:*"],
    )
  }

  # GlueJobOperator: get_job (MWAA Serverless's build checks the job exists before starting it,
  # unlike the public provider 9.38 source; slice 1 finding), start_job_run, get_job_run
  # (polling), get_job_runs (resuming on retry), batch_stop_job_run (on kill). No UpdateJob.
  statement {
    sid    = "RunBronzeJobs"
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

# Pipeline metrics from the workflow logs (D7): a task prints a marker line, and the filter counts
# it. Slice 1 proves the mechanism with the gate's resolve task; slice 3 counts mark_done's line
# for the freshness alarm.
resource "aws_cloudwatch_log_metric_filter" "gate_done" {
  name           = "lhs-gate-done"
  log_group_name = aws_cloudwatch_log_group.airflow.name
  pattern        = "{ $.event = \"lhs_gate_done *\" }"

  metric_transformation {
    namespace = "lhs/pipeline"
    name      = "GateDaysDone"
    value     = "1"
    unit      = "Count"
  }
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
      ["${aws_cloudwatch_log_group.ecs_gate.arn}:log-stream:*"],
      [for g in aws_cloudwatch_log_group.pipeline : "${g.arn}:log-stream:*"],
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

# Throwaway task role for the gate: no permissions at all. The container calls
# sts:GetCallerIdentity (which needs none) to show which role it runs as (check 7).
resource "aws_iam_role" "gate_task" {
  name               = "lhs-gate-task"
  description        = "Slice 1 gate: task role of the throwaway echo task (no permissions)"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_trust.json
}

# A public image (the AWS CLI on Amazon Linux, multi-arch) with a shell entry point, so the
# workflow passes one command string. Replaced by the pipeline image in slice 2.
resource "aws_ecs_task_definition" "gate" {
  family                   = "lhs-gate"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "256"
  memory                   = "512"
  execution_role_arn       = aws_iam_role.ecs_execution.arn
  task_role_arn            = aws_iam_role.gate_task.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }

  container_definitions = jsonencode([
    {
      name       = local.gate_container
      image      = "public.ecr.aws/aws-cli/aws-cli:latest"
      essential  = true
      entryPoint = ["/bin/sh", "-c"]
      command    = ["echo hello from the gate task; aws sts get-caller-identity"]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = aws_cloudwatch_log_group.ecs_gate.name
          awslogs-region        = var.region
          awslogs-stream-prefix = "gate"
        }
      }
    }
  ])
}

# --- Workflows ----------------------------------------------------------------------------------
# YAML rendered from airflow/gate/workflows and a zip of airflow/gate/code, uploaded under keys
# that carry their content hash. MWAA Serverless snapshots both on create and update, so a new
# key is what makes Terraform update the workflow; no bucket versioning is needed (slice 1
# finding: D6's open question).

data "archive_file" "gate_code" {
  type        = "zip"
  source_dir  = "${local.gate_dir}/code"
  output_path = "${path.module}/.build/gate_code.zip"
  excludes    = ["**/__pycache__/**", "**/*.pyc", "**/.DS_Store"]
}

resource "aws_s3_object" "gate_code" {
  bucket = aws_s3_bucket.zone["airflow"].id
  key    = "gate/code/gate-${data.archive_file.gate_code.output_md5}.zip"
  source = data.archive_file.gate_code.output_path
  etag   = data.archive_file.gate_code.output_md5
}

locals {
  # lhs_gate_sched (check 4, scheduled case) was deployed for one run of the check and then removed:
  # its end_date did not stop the schedule (As built: slice 1). Its template stays for the record.
  gate_workflows = toset(["lhs_gate_chain", "lhs_gate_skip", "lhs_gate_queue", "lhs_gate_fail"])

  gate_yaml = {
    for w in local.gate_workflows : w => templatefile("${local.gate_dir}/workflows/${w}.yaml.tftpl", {
      ops_bucket        = local.bucket_names["ops"]
      cluster           = aws_ecs_cluster.lhs.name
      task_definition   = aws_ecs_task_definition.gate.family
      container         = local.gate_container
      subnets           = jsonencode([for s in aws_subnet.public : s.id])
      security_groups   = jsonencode([aws_security_group.ecs_tasks.id])
      ecs_log_group     = aws_cloudwatch_log_group.ecs_gate.name
      ecs_stream_prefix = "gate"
      region            = var.region
    })
  }
}

resource "aws_s3_object" "gate_workflow" {
  for_each = local.gate_workflows

  bucket       = aws_s3_bucket.zone["airflow"].id
  key          = "gate/workflows/${each.key}-${md5(local.gate_yaml[each.key])}.yaml"
  content      = local.gate_yaml[each.key]
  content_type = "application/yaml"
}

resource "awscc_mwaaserverless_workflow" "gate" {
  for_each = local.gate_workflows

  name        = each.key
  description = "Slice 1 gate workflow (docs/airflow-design.md)"
  role_arn    = aws_iam_role.airflow.arn

  definition_s3_location = {
    bucket     = aws_s3_object.gate_workflow[each.key].bucket
    object_key = aws_s3_object.gate_workflow[each.key].key
  }

  code = {
    s3_location = {
      bucket     = aws_s3_object.gate_code.bucket
      object_key = aws_s3_object.gate_code.key
    }
  }

  logging_configuration = {
    log_group_name = aws_cloudwatch_log_group.airflow.name
  }

  tags = local.awscc_tags

  # The role's policy must exist before the service validates the role and reads the objects.
  depends_on = [aws_iam_role_policy.airflow]
}

# --- Failure events (D7) ------------------------------------------------------------------------
# Slice 1 proves the events arrive by sending them to a log group; slice 3 adds the SNS topic and
# email. EventBridge's CloudWatch Logs target wants a group under /aws/events/.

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
