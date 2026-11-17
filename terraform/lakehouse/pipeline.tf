# The pipeline steps as ECS Fargate tasks (airflow design D2, D3, D6; ADR 0022): the ECR repository
# the image is pushed to, and one task definition per step role, each running the image pinned by
# digest under the step's existing role. The cluster, the execution role and the network are in
# airflow.tf and network.tf.

locals {
  pipeline_repository = "lhs-pipeline"
  pipeline_container  = "pipeline" # the container name the workflows override the command of

  # One task definition per role (ADR 0022, decision 2). Sizes: slice 2 measured peaks of 0.53 GB
  # and about a quarter of a vCPU, so 0.5 vCPU / 1 GB (slice 3); the simulator backfill overrides
  # them at run time (workflows.tf).
  pipeline_steps = {
    sim = {
      family    = "lhs-sim"
      task_role = aws_iam_role.simulator_writer
      cpu       = "512"
      memory    = "1024"
    }
    dbt = {
      family    = "lhs-dbt"
      task_role = aws_iam_role.dbt
      cpu       = "512"
      memory    = "1024"
    }
    reconcile = {
      family    = "lhs-reconcile"
      task_role = aws_iam_role.reconcile
      cpu       = "512"
      memory    = "1024"
    }
  }

  # Task definitions exist only once an image has been pushed (scripts/image_push.sh writes the
  # digest to image.auto.tfvars), so a rebuild's first apply creates the repository to push to.
  pipeline_task_steps = var.pipeline_image_digest == null ? {} : local.pipeline_steps

  # Names, not resource attributes, so lhs-airflow's policy doesn't depend on the task
  # definitions existing.
  pipeline_family_arns = [
    for s in local.pipeline_steps :
    "arn:aws:ecs:${var.region}:${var.showcase_account_id}:task-definition/${s.family}:*"
  ]
}

resource "aws_ecr_repository" "pipeline" {
  name                 = local.pipeline_repository
  image_tag_mutability = "MUTABLE" # `main` moves with each push; runs pin the digest instead
  force_delete         = true      # disposable with the stack (ADR 0012)

  image_scanning_configuration {
    scan_on_push = true # basic scanning, free
  }
}

resource "aws_ecr_lifecycle_policy" "pipeline" {
  repository = aws_ecr_repository.pipeline.name

  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep the last 5 images"
      selection = {
        tagStatus   = "any"
        countType   = "imageCountMoreThan"
        countNumber = 5
      }
      action = { type = "expire" }
    }]
  })
}

resource "aws_cloudwatch_log_group" "pipeline" {
  for_each = local.pipeline_steps

  name              = "/lhs/ecs/${each.key}"
  retention_in_days = 14
}

resource "aws_ecs_task_definition" "pipeline" {
  for_each = local.pipeline_task_steps

  family                   = each.value.family
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = each.value.cpu
  memory                   = each.value.memory
  execution_role_arn       = aws_iam_role.ecs_execution.arn
  task_role_arn            = each.value.task_role.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }

  container_definitions = jsonencode([
    {
      name      = local.pipeline_container
      image     = "${aws_ecr_repository.pipeline.repository_url}@${var.pipeline_image_digest}"
      essential = true
      # The image has no entry point; the run passes the script and its arguments, e.g.
      # ["scripts/dbt_run.sh", "day", "2026-11-03"]. This default only prints the usage.
      command = ["scripts/${each.key == "sim" ? "sim_run" : "dbt_run"}.sh"]
      environment = [
        { name = "AWS_REGION", value = var.region },
        { name = "AWS_DEFAULT_REGION", value = var.region },
      ]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = aws_cloudwatch_log_group.pipeline[each.key].name
          awslogs-region        = var.region
          awslogs-stream-prefix = each.key
        }
      }
    }
  ])
}
