output "bucket_names" {
  description = "Bucket name per zone."
  value       = local.bucket_names
}

output "simulator_writer_role_arn" {
  description = "Role the lhs-simulator CLI profile assumes (runbook step 10)."
  value       = aws_iam_role.simulator_writer.arn
}

output "bronze_job_names" {
  description = "Glue job name per bronze run mode."
  value       = { for k, j in aws_glue_job.bronze : k => j.name }
}

output "dbt_role_arn" {
  description = "Role the lhs-dbt CLI profile assumes (pipeline: bronze to silver and gold)."
  value       = aws_iam_role.dbt.arn
}

output "reconcile_role_arn" {
  description = "Role the lhs-reconcile CLI profile assumes (test-only: reads truth)."
  value       = aws_iam_role.reconcile.arn
}

output "athena_workgroups" {
  description = "Athena workgroup per role."
  value       = { for k, w in aws_athena_workgroup.lhs : k => w.name }
}

output "glue_databases" {
  description = "Glue databases for dbt (with _dev twins) and truth."
  value       = concat(sort(keys(local.dbt_databases)), [aws_glue_catalog_database.truth.name])
}

output "airflow_role_arn" {
  description = "Execution role of the MWAA Serverless workflows (no data access)."
  value       = aws_iam_role.airflow.arn
}

output "ecs_cluster" {
  description = "ECS cluster the pipeline steps run in."
  value       = aws_ecs_cluster.lhs.name
}

output "pipeline_repository_url" {
  description = "ECR repository scripts/image_push.sh pushes the pipeline image to."
  value       = aws_ecr_repository.pipeline.repository_url
}

output "pipeline_task_definitions" {
  description = "ECS task definition (family:revision) per pipeline step; empty until an image is pushed."
  value       = { for k, t in aws_ecs_task_definition.pipeline : k => "${t.family}:${t.revision}" }
}

output "ecs_network" {
  description = "Subnets and security group for aws ecs run-task (awsvpcConfiguration)."
  value = {
    subnets         = [for s in aws_subnet.public : s.id]
    security_groups = [aws_security_group.ecs_tasks.id]
  }
}

output "workflow_arns" {
  description = "The pipeline's MWAA Serverless workflows, by name."
  value       = { for k, w in awscc_mwaaserverless_workflow.pipeline : k => w.workflow_arn }
}

output "workflow_yaml" {
  description = "Rendered workflow YAML, by name, for local Airflow (airflow/local)."
  value       = local.workflow_yaml
}

output "alerts_topic_arn" {
  description = "SNS topic of the pipeline alerts."
  value       = aws_sns_topic.alerts.arn
}

output "motherduck_role_arn" {
  description = "Role the lhs-motherduck CLI profile assumes (MotherDuck and DuckDB read silver and gold, ADR 0027)."
  value       = aws_iam_role.motherduck.arn
}

output "msk_bootstrap" {
  description = "MSK Serverless bootstrap address (SASL/IAM), or \"none\" when no streaming window is open."
  value       = local.msk_bootstrap
}

output "stream_producer_network" {
  description = "Network for `aws ecs run-task` of the stream producer: subnets and its security group."
  value = {
    subnets        = [for s in aws_subnet.public : s.id]
    security_group = aws_security_group.stream_producer.id
  }
}

output "pii_reader_role_arns" {
  description = "Roles that read lhs_gold_pii through Lake Formation (phase 3 slice 3, ADR 0039)."
  value       = { for k, r in aws_iam_role.pii_reader : k => r.arn }
}

output "agent_role_arn" {
  description = "lhs-agent: the agent's MCP server and harness, read-only on masked lhs_gold (ADR 0045)."
  value       = aws_iam_role.agent.arn
}

output "agent_inference_profile" {
  description = "The agent's Bedrock inference profile (phase 4 D3, D7 as built); lhs-agent may also invoke Opus 5.5's."
  value       = local.agent_inference_profile
}
