# Streaming (docs/streaming-design.md; ADRs 0029-0033): MSK Serverless, a Glue 6.0 streaming job
# and a producer task, in windows. Everything that bills by the hour exists only while
# `streaming_enabled` is true (ADR 0029): the MSK cluster, the Glue VPC connection, the interface
# endpoints (ADR 0032) and the window guard. Everything that costs nothing idle is always here:
# the Glue database, roles, security groups, log groups, job code and the job and task
# definitions.
#
# Slice 1 (the gate) ran spark/glue/stream_gate.py: 1,000 messages from a producer task, through
# MSK with IAM auth, into lhs_stream.gate_events; its job stays defined for the record.
# Slice 3: the producer task runs scripts/stream_produce.sh (`sim stream`, ADR 0030), and the job
# lhs-stream-transactions runs spark/glue/stream_entry.py (`lhs_stream`, ADRs 0031, 0033, 0034)
# into lhs_stream.transaction_events and lhs_stream.spend_by_minute.

locals {
  stream_on           = var.streaming_enabled
  stream_db           = "lhs_stream"
  stream_prefix       = "warehouse/${local.stream_db}.db"
  stream_jobs_prefix  = "jobs/stream"
  stream_checkpoints  = "streaming/checkpoints"
  stream_log_dir      = "/lhs/glue/stream"
  msk_cluster_name    = "lhs-stream"
  stream_topic_prefix = "lhs." # every topic of the showcase: lhs.gate.v1, lhs.transactions.v1, .v2
  stream_group_prefix = "lhs-stream"
  # A name, so lhs-airflow's policy doesn't depend on the task definition existing (pipeline.tf).
  stream_producer_family = "lhs-stream-producer"

  # Spark's Kafka source for Spark 4.1.1 (Scala 2.13) and its dependencies, plus the MSK IAM auth
  # library; fetched by spark/scripts/fetch_stream_jars.sh, which pins the same versions.
  stream_jars = [
    "spark-sql-kafka-0-10_2.13-4.1.1.jar",
    "spark-token-provider-kafka-0-10_2.13-4.1.1.jar",
    "kafka-clients-3.9.1.jar",
    "commons-pool2-2.12.1.jar",
    "aws-msk-iam-auth-2.4.0-all.jar",
  ]
  stream_jar_dir = "${local.repo}/spark/.jars/stream"
  # Spark's Avro functions for the Avro stream (ADR 0041); Glue doesn't bundle them. Fetched by
  # spark/scripts/fetch_jars.sh, since the local tests need it too.
  stream_avro_jar = "spark-avro_2.13-4.1.1.jar"
  stream_jar_paths = merge(
    { for j in local.stream_jars : j => "${local.stream_jar_dir}/${j}" },
    { (local.stream_avro_jar) = "${local.repo}/spark/.jars/${local.stream_avro_jar}" },
  )

  # The AWS APIs the Glue job calls from inside the VPC, which has no NAT (ADR 0032). S3 has the
  # gateway endpoint in network.tf.
  stream_endpoints = toset(["glue", "sts", "logs", "monitoring"])

  # Bootstrap address, known only while the cluster exists.
  msk_bootstrap = local.stream_on ? data.aws_msk_bootstrap_brokers.stream[0].bootstrap_brokers_sasl_iam : "none"

  stream_spark_conf = join(" --conf ", [
    "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.catalog.lhs=org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.lhs.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog",
    "spark.sql.catalog.lhs.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
    "spark.sql.catalog.lhs.warehouse=${local.warehouse}",
    "spark.sql.session.timeZone=UTC",
  ])

  kafka_arn_base = "arn:aws:kafka:${var.region}:${var.showcase_account_id}"
}

resource "aws_glue_catalog_database" "stream" {
  name         = local.stream_db
  description  = "Streamed transaction events (phase 2), written by the Glue streaming job"
  location_uri = "s3://${local.bucket_names["lakehouse"]}/${local.stream_prefix}"
}

# --- Security groups (always present, free) -------------------------------------------------

# The Glue job's interfaces. Glue requires a self-referencing rule so its workers can talk.
resource "aws_security_group" "stream_glue" {
  name        = "lhs-stream-glue"
  description = "Glue streaming job in the VPC"
  vpc_id      = aws_vpc.lhs.id
}

resource "aws_vpc_security_group_ingress_rule" "stream_glue_self" {
  security_group_id            = aws_security_group.stream_glue.id
  description                  = "Glue workers to each other (required by Glue)"
  ip_protocol                  = "tcp"
  from_port                    = 0
  to_port                      = 65535
  referenced_security_group_id = aws_security_group.stream_glue.id
}

resource "aws_vpc_security_group_egress_rule" "stream_glue_all" {
  security_group_id = aws_security_group.stream_glue.id
  description       = "MSK, the interface endpoints and S3 (no route beyond the VPC)"
  ip_protocol       = "-1"
  cidr_ipv4         = "0.0.0.0/0"
}

# The producer task: outbound only, like the other ECS tasks, but its own group so MSK can name it.
resource "aws_security_group" "stream_producer" {
  name        = "lhs-stream-producer"
  description = "Stream producer ECS task: outbound only"
  vpc_id      = aws_vpc.lhs.id
}

resource "aws_vpc_security_group_egress_rule" "stream_producer_all" {
  security_group_id = aws_security_group.stream_producer.id
  description       = "MSK and AWS APIs"
  ip_protocol       = "-1"
  cidr_ipv4         = "0.0.0.0/0"
}

# MSK Serverless: port 9098 (SASL/IAM) from the producer and the Glue job only.
resource "aws_security_group" "msk" {
  name        = "lhs-msk"
  description = "MSK Serverless: IAM-authenticated Kafka from the producer and the Glue job"
  vpc_id      = aws_vpc.lhs.id
}

resource "aws_vpc_security_group_ingress_rule" "msk" {
  for_each = {
    producer = aws_security_group.stream_producer.id
    glue     = aws_security_group.stream_glue.id
  }

  security_group_id            = aws_security_group.msk.id
  description                  = "Kafka over IAM from the ${each.key}"
  ip_protocol                  = "tcp"
  from_port                    = 9098
  to_port                      = 9098
  referenced_security_group_id = each.value
}

# The interface endpoints: HTTPS from everything in the VPC that calls AWS. Private DNS sends the
# batch ECS tasks' STS and Logs calls through the endpoints too while a window is open, so their
# group is allowed as well.
resource "aws_security_group" "stream_endpoints" {
  name        = "lhs-stream-endpoints"
  description = "Interface endpoints for the streaming window"
  vpc_id      = aws_vpc.lhs.id
}

resource "aws_vpc_security_group_ingress_rule" "stream_endpoints" {
  for_each = {
    glue      = aws_security_group.stream_glue.id
    producer  = aws_security_group.stream_producer.id
    ecs_tasks = aws_security_group.ecs_tasks.id
  }

  security_group_id            = aws_security_group.stream_endpoints.id
  description                  = "HTTPS from ${each.key}"
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
  referenced_security_group_id = each.value
}

# --- The window (billed by the hour) -----------------------------------------------------------

resource "aws_msk_serverless_cluster" "stream" {
  count = local.stream_on ? 1 : 0

  cluster_name = local.msk_cluster_name

  vpc_config {
    subnet_ids         = [for s in aws_subnet.public : s.id]
    security_group_ids = [aws_security_group.msk.id]
  }

  client_authentication {
    sasl {
      iam {
        enabled = true
      }
    }
  }
}

data "aws_msk_bootstrap_brokers" "stream" {
  count = local.stream_on ? 1 : 0

  cluster_arn = aws_msk_serverless_cluster.stream[0].arn
}

resource "aws_vpc_endpoint" "stream" {
  for_each = local.stream_on ? local.stream_endpoints : toset([])

  vpc_id              = aws_vpc.lhs.id
  service_name        = "com.amazonaws.${var.region}.${each.key}"
  vpc_endpoint_type   = "Interface"
  subnet_ids          = [for s in aws_subnet.public : s.id]
  security_group_ids  = [aws_security_group.stream_endpoints.id]
  private_dns_enabled = true

  tags = { Name = "lhs-stream-${each.key}" }
}

# The Glue job's way into the VPC: one subnet (Glue uses one), its own security group.
resource "aws_glue_connection" "stream" {
  count = local.stream_on ? 1 : 0

  name            = "lhs-stream-vpc"
  description     = "Glue streaming job into the lakehouse VPC, to reach MSK Serverless"
  connection_type = "NETWORK"

  physical_connection_requirements {
    availability_zone      = aws_subnet.public["a"].availability_zone
    subnet_id              = aws_subnet.public["a"].id
    security_group_id_list = [aws_security_group.stream_glue.id]
  }
}

# Cost guard (ADR 0029): one email 8 hours after the window opened. Destroyed with the window, so
# it only fires for a window left open. The time is fixed when the schedule is created.
resource "aws_scheduler_schedule" "stream_guard" {
  count = local.stream_on ? 1 : 0

  name                         = "lhs-stream-window-guard"
  description                  = "Email the owner if the streaming window is still open after 8 hours"
  schedule_expression          = "at(${formatdate("YYYY-MM-DD'T'hh:mm:ss", timeadd(timestamp(), "8h"))})"
  schedule_expression_timezone = "UTC"
  action_after_completion      = "NONE"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_sns_topic.alerts.arn
    role_arn = aws_iam_role.stream_guard.arn
    input    = "lhs streaming: the window (MSK Serverless lhs-stream, about $1.50 an hour) has been open for 8 hours. Close it: stop the Glue job lhs-stream-transactions (or lhs-stream-gate) if it is running, then streaming_enabled = false in terraform/lakehouse/terraform.tfvars and terraform apply."
  }

  lifecycle {
    ignore_changes = [schedule_expression] # timestamp() changes on every plan
  }
}

# --- Job code and logs (always present) --------------------------------------------------------

resource "aws_s3_object" "stream_gate_script" {
  bucket = aws_s3_bucket.zone["ops"].id
  key    = "${local.stream_jobs_prefix}/stream_gate.py"
  source = "${local.repo}/spark/glue/stream_gate.py"
  etag   = filemd5("${local.repo}/spark/glue/stream_gate.py")
}

resource "aws_s3_object" "stream_jar" {
  for_each = local.stream_jar_paths

  bucket = aws_s3_bucket.zone["ops"].id
  key    = "${local.stream_jobs_prefix}/jars/${each.key}"
  source = each.value
  # Not etag: the two ~10 MB jars go up in parts, so S3's ETag is never their MD5 and every plan
  # would show a change. source_hash is compared locally.
  source_hash = filemd5(each.value)
}

# Slice 3: the job's entry point, the spark/src zip (lhs_bronze and lhs_stream; the same archive
# as the bronze jobs', copied under the stream prefix so the stream role reads only its own
# code) and the spec it builds the message schema from (ADR 0030).
resource "aws_s3_object" "stream_entry" {
  bucket = aws_s3_bucket.zone["ops"].id
  key    = "${local.stream_jobs_prefix}/stream_entry.py"
  source = "${local.repo}/spark/glue/stream_entry.py"
  etag   = filemd5("${local.repo}/spark/glue/stream_entry.py")
}

resource "aws_s3_object" "stream_code" {
  bucket = aws_s3_bucket.zone["ops"].id
  key    = "${local.stream_jobs_prefix}/lhs_spark.zip"
  source = data.archive_file.lhs_bronze.output_path
  etag   = data.archive_file.lhs_bronze.output_md5
}

resource "aws_s3_object" "stream_spec" {
  bucket = aws_s3_bucket.zone["ops"].id
  key    = "${local.stream_jobs_prefix}/platforms.yml"
  source = "${local.repo}/simulator/config/platforms.yml"
  etag   = filemd5("${local.repo}/simulator/config/platforms.yml")
}

resource "aws_cloudwatch_log_group" "stream" {
  for_each = toset(["error", "output"])

  name              = "${local.stream_log_dir}/${each.key}"
  retention_in_days = 14
}

resource "aws_cloudwatch_log_group" "stream_producer" {
  name              = "/lhs/ecs/stream-producer"
  retention_in_days = 14
}

# --- The Glue streaming job (slice 1: the gate) -------------------------------------------------

resource "aws_glue_job" "stream_gate" {
  name              = "lhs-stream-gate"
  description       = "Slice 1 gate: read lhs.gate.v1 from MSK Serverless, append to lhs_stream.gate_events"
  role_arn          = aws_iam_role.stream_glue.arn
  glue_version      = "6.0"
  worker_type       = "G.1X"
  number_of_workers = 2   # the minimum (2 DPU)
  timeout           = 360 # minutes: ends a forgotten job (ADR 0029)
  max_retries       = 0
  connections       = local.stream_on ? [aws_glue_connection.stream[0].name] : []

  execution_property {
    max_concurrent_runs = 1
  }

  command {
    name            = "gluestreaming"
    script_location = "s3://${aws_s3_object.stream_gate_script.bucket}/${aws_s3_object.stream_gate_script.key}"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"           = "python"
    "--datalake-formats"       = "iceberg"
    "--conf"                   = local.stream_spark_conf
    "--extra-jars"             = join(",", [for j in aws_s3_object.stream_jar : "s3://${j.bucket}/${j.key}"])
    "--custom-logGroup-prefix" = local.stream_log_dir
    "--job-bookmark-option"    = "job-bookmark-disable"
    "--bootstrap"              = local.msk_bootstrap
    "--topic"                  = "lhs.gate.v1"
    "--table"                  = "lhs.${local.stream_db}.gate_events"
    "--checkpoint"             = "s3://${local.bucket_names["ops"]}/${local.stream_checkpoints}/gate"
    "--group-prefix"           = local.stream_group_prefix
  }

  depends_on = [aws_cloudwatch_log_group.stream]
}

# --- The Glue streaming job (slice 3: lhs_stream) ---------------------------------------------
# Runs until stopped (`aws glue batch-stop-job-run`) or the 6-hour timeout. Start it only after
# the topic exists (`stream_produce.sh create-topic`; slice 1's finding). `--run-mode check
# --days FIRST:LAST` runs `stream check` instead and ends.

resource "aws_glue_job" "stream" {
  name              = "lhs-stream-transactions"
  description       = "lhs.transactions.v2 (Avro, ADR 0041) from MSK Serverless to lhs_stream.transaction_events and spend_by_minute"
  role_arn          = aws_iam_role.stream_glue.arn
  glue_version      = "6.0"
  worker_type       = "G.1X"
  number_of_workers = 2   # the minimum (2 DPU)
  timeout           = 360 # minutes: ends a forgotten job (ADR 0029)
  max_retries       = 0
  connections       = local.stream_on ? [aws_glue_connection.stream[0].name] : []

  execution_property {
    max_concurrent_runs = 1 # one query per checkpoint
  }

  command {
    name            = "gluestreaming"
    script_location = "s3://${aws_s3_object.stream_entry.bucket}/${aws_s3_object.stream_entry.key}"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"           = "python"
    "--datalake-formats"       = "iceberg"
    "--conf"                   = local.stream_spark_conf
    "--extra-jars"             = join(",", [for j in aws_s3_object.stream_jar : "s3://${j.bucket}/${j.key}"])
    "--extra-py-files"         = "s3://${aws_s3_object.stream_code.bucket}/${aws_s3_object.stream_code.key}"
    "--custom-logGroup-prefix" = local.stream_log_dir
    "--job-bookmark-option"    = "job-bookmark-disable"
    "--run-mode"               = "stream"
    "--bootstrap"              = local.msk_bootstrap
    "--topic"                  = aws_glue_schema.transactions_v2.schema_name
    "--value-format"           = "avro"
    "--checkpoint"             = "s3://${local.bucket_names["ops"]}/${local.stream_checkpoints}/lhs_stream"
    "--group-prefix"           = local.stream_group_prefix
    "--spec"                   = "s3://${aws_s3_object.stream_spec.bucket}/${aws_s3_object.stream_spec.key}"
    "--region"                 = var.region
    # Job and observability metrics in CloudWatch (namespace Glue), for the console's Metrics
    # charts: records and time per micro-batch, memory, executors. Without these flags Glue
    # publishes nothing, and runs can't be charted afterwards (slice 4).
    "--enable-metrics"               = "true"
    "--enable-observability-metrics" = "true"
  }

  depends_on = [aws_cloudwatch_log_group.stream]
}

# --- The producer task --------------------------------------------------------------------------

resource "aws_ecs_task_definition" "stream_producer" {
  count = var.pipeline_image_digest == null ? 0 : 1

  family                   = local.stream_producer_family
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "256"
  memory                   = "512"
  execution_role_arn       = aws_iam_role.ecs_execution.arn
  task_role_arn            = aws_iam_role.stream_producer.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }

  container_definitions = jsonencode([
    {
      name      = local.pipeline_container
      image     = "${aws_ecr_repository.pipeline.repository_url}@${var.pipeline_image_digest}"
      essential = true
      # The default creates the topic; a replay overrides the command:
      # ["scripts/stream_produce.sh", "replay", "2026-10-15", "2026-10-21", "--speed", "0"].
      command = ["scripts/stream_produce.sh", "create-topic"]
      environment = [
        { name = "AWS_REGION", value = var.region },
        { name = "AWS_DEFAULT_REGION", value = var.region },
        { name = "LHS_KAFKA_BOOTSTRAP", value = local.msk_bootstrap },
      ]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = aws_cloudwatch_log_group.stream_producer.name
          awslogs-region        = var.region
          awslogs-stream-prefix = "stream-producer"
        }
      }
    }
  ])
}

# --- Roles --------------------------------------------------------------------------------------

# lhs-stream-glue: only Glue, only this account's stream jobs.
data "aws_iam_policy_document" "stream_glue_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [var.showcase_account_id]
    }

    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values   = ["arn:aws:glue:${var.region}:${var.showcase_account_id}:job/lhs-stream-*"]
    }
  }
}

resource "aws_iam_role" "stream_glue" {
  name               = "lhs-stream-glue"
  description        = "Glue streaming job: MSK to Iceberg tables in lhs_stream"
  assume_role_policy = data.aws_iam_policy_document.stream_glue_trust.json
}

data "aws_iam_policy_document" "stream_glue" {
  # Kafka: read the showcase's topics, as consumer groups with the stream prefix.
  statement {
    sid       = "KafkaConnect"
    effect    = "Allow"
    actions   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"]
    resources = ["${local.kafka_arn_base}:cluster/${local.msk_cluster_name}/*"]
  }

  statement {
    sid       = "KafkaReadTopics"
    effect    = "Allow"
    actions   = ["kafka-cluster:DescribeTopic", "kafka-cluster:ReadData"]
    resources = ["${local.kafka_arn_base}:topic/${local.msk_cluster_name}/*/${local.stream_topic_prefix}*"]
  }

  statement {
    sid       = "KafkaGroups"
    effect    = "Allow"
    actions   = ["kafka-cluster:DescribeGroup", "kafka-cluster:AlterGroup"]
    resources = ["${local.kafka_arn_base}:group/${local.msk_cluster_name}/*/${local.stream_group_prefix}*"]
  }

  # Stream tables only.
  statement {
    sid       = "ListStreamWarehouse"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.zone["lakehouse"].arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = [local.stream_prefix, "${local.stream_prefix}/*"]
    }
  }

  statement {
    sid    = "ReadWriteStreamWarehouse"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:AbortMultipartUpload",
    ]
    resources = ["${aws_s3_bucket.zone["lakehouse"].arn}/${local.stream_prefix}/*"]
  }

  # Checkpoints (offsets and state) and the job's own code and jars.
  statement {
    sid       = "ListCheckpoints"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.zone["ops"].arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = [local.stream_checkpoints, "${local.stream_checkpoints}/*"]
    }
  }

  statement {
    sid    = "ReadWriteCheckpoints"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:AbortMultipartUpload",
    ]
    resources = ["${aws_s3_bucket.zone["ops"].arn}/${local.stream_checkpoints}/*"]
  }

  statement {
    sid       = "ReadJobCode"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.zone["ops"].arn}/${local.stream_jobs_prefix}/*"]
  }

  # `stream check` compares with bronze's transactions (ADR 0033): read that one table, nothing
  # else of bronze, nothing of truth (ADR 0017).
  statement {
    sid       = "ListBronzeTransactions"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.zone["lakehouse"].arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["${local.bronze_prefix}/transactions", "${local.bronze_prefix}/transactions/*"]
    }
  }

  statement {
    sid       = "ReadBronzeTransactions"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.zone["lakehouse"].arn}/${local.bronze_prefix}/transactions/*"]
  }

  statement {
    sid     = "BronzeTransactionsCatalog"
    effect  = "Allow"
    actions = ["glue:GetDatabase", "glue:GetTable"]
    resources = [
      local.glue_catalog_arn,
      aws_glue_catalog_database.bronze.arn,
      "arn:aws:glue:${var.region}:${var.showcase_account_id}:table/${local.bronze_db}/transactions",
    ]
  }

  # Iceberg's Glue catalog in lhs_stream, and the job's VPC connection.
  statement {
    sid    = "StreamCatalog"
    effect = "Allow"
    actions = [
      "glue:GetDatabase",
      "glue:GetTable",
      "glue:GetTables",
      "glue:CreateTable",
      "glue:UpdateTable",
    ]
    resources = [
      local.glue_catalog_arn,
      aws_glue_catalog_database.stream.arn,
      "arn:aws:glue:${var.region}:${var.showcase_account_id}:table/${local.stream_db}/*",
    ]
  }

  statement {
    sid       = "OwnConnection"
    effect    = "Allow"
    actions   = ["glue:GetConnection"]
    resources = [local.glue_catalog_arn, "arn:aws:glue:${var.region}:${var.showcase_account_id}:connection/lhs-stream-vpc"]
  }

  # Glue places the job's interfaces in the VPC with the job's role. The Describe calls take no
  # resource (EC2 doesn't scope them); creating and deleting interfaces is limited to this VPC's
  # subnets and the job's security group.
  statement {
    sid    = "VpcDescribe"
    effect = "Allow"
    actions = [
      "ec2:DescribeNetworkInterfaces",
      "ec2:DescribeSubnets",
      "ec2:DescribeSecurityGroups",
      "ec2:DescribeVpcs",
      "ec2:DescribeVpcAttribute",
      "ec2:DescribeVpcEndpoints",
      "ec2:DescribeRouteTables",
    ]
    resources = ["*"]
  }

  statement {
    sid     = "VpcInterfaces"
    effect  = "Allow"
    actions = ["ec2:CreateNetworkInterface", "ec2:DeleteNetworkInterface", "ec2:CreateTags", "ec2:DeleteTags"]
    resources = concat(
      ["arn:aws:ec2:${var.region}:${var.showcase_account_id}:network-interface/*"],
      [for s in aws_subnet.public : s.arn],
      [aws_security_group.stream_glue.arn],
    )
  }

  statement {
    sid    = "WriteOwnLogs"
    effect = "Allow"
    actions = [
      "logs:CreateLogGroup",
      "logs:CreateLogStream",
      "logs:PutLogEvents",
      "logs:DescribeLogStreams",
    ]
    resources = flatten([
      for g in aws_cloudwatch_log_group.stream : [g.arn, "${g.arn}:log-stream:*"]
    ])
  }

  # The job's metrics (--enable-metrics, --enable-observability-metrics). PutMetricData takes no
  # resource; the namespace condition limits it to Glue's. Reached through the monitoring endpoint.
  statement {
    sid       = "PutGlueMetrics"
    effect    = "Allow"
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"]

    condition {
      test     = "StringEquals"
      variable = "cloudwatch:namespace"
      values   = ["Glue"]
    }
  }
}

resource "aws_iam_role_policy" "stream_glue" {
  name   = "stream-glue"
  role   = aws_iam_role.stream_glue.id
  policy = data.aws_iam_policy_document.stream_glue.json
}

# lhs-stream-producer: the producer task's role (ECS, and the admin's CLI like the other step
# roles). Writes the showcase's topics; creates them (MSK Serverless doesn't auto-create).
resource "aws_iam_role" "stream_producer" {
  name               = "lhs-stream-producer"
  description        = "Stream producer: publish to the showcase's Kafka topics"
  assume_role_policy = data.aws_iam_policy_document.step_role_trust.json
}

data "aws_iam_policy_document" "stream_producer" {
  statement {
    sid    = "KafkaConnect"
    effect = "Allow"
    actions = [
      "kafka-cluster:Connect",
      "kafka-cluster:DescribeCluster",
      "kafka-cluster:WriteDataIdempotently",
    ]
    resources = ["${local.kafka_arn_base}:cluster/${local.msk_cluster_name}/*"]
  }

  statement {
    sid    = "KafkaWriteTopics"
    effect = "Allow"
    actions = [
      "kafka-cluster:CreateTopic",
      "kafka-cluster:DescribeTopic",
      "kafka-cluster:WriteData",
    ]
    resources = ["${local.kafka_arn_base}:topic/${local.msk_cluster_name}/*/${local.stream_topic_prefix}*"]
  }
}

data "aws_iam_policy_document" "stream_producer_landing" {
  # `sim stream` reads the landing days it replays (slice 2's finding): transactions only.
  statement {
    sid       = "ListLandingTransactions"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.zone["landing"].arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["expense_product/transactions/*"]
    }
  }

  statement {
    sid       = "ReadLandingTransactions"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.zone["landing"].arn}/expense_product/transactions/*"]
  }
}

resource "aws_iam_role_policy" "stream_producer_landing" {
  name   = "stream-producer-landing"
  role   = aws_iam_role.stream_producer.id
  policy = data.aws_iam_policy_document.stream_producer_landing.json
}

resource "aws_iam_role_policy" "stream_producer" {
  name   = "stream-producer"
  role   = aws_iam_role.stream_producer.id
  policy = data.aws_iam_policy_document.stream_producer.json
}

# lhs-stream-guard: lets EventBridge Scheduler publish the window guard's email, nothing else.
data "aws_iam_policy_document" "stream_guard_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["scheduler.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [var.showcase_account_id]
    }
  }
}

resource "aws_iam_role" "stream_guard" {
  name               = "lhs-stream-guard"
  description        = "EventBridge Scheduler: the streaming window guard's email"
  assume_role_policy = data.aws_iam_policy_document.stream_guard_trust.json
}

data "aws_iam_policy_document" "stream_guard" {
  statement {
    effect    = "Allow"
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alerts.arn]
  }
}

resource "aws_iam_role_policy" "stream_guard" {
  name   = "stream-guard"
  role   = aws_iam_role.stream_guard.id
  policy = data.aws_iam_policy_document.stream_guard.json
}
