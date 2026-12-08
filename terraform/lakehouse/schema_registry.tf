# The Kafka contract (phase 3 slice 4, D3; ADR 0041): the Glue Schema Registry and the Avro schema
# of lhs.transactions.v2. Both cost nothing idle ("serverless and free to use", AWS Glue docs), so
# they are always here, not behind streaming_enabled.
#
# The definition is contracts/kafka/lhs.transactions.v2.avsc, generated from platforms.yml by
# `sim avro-schema` (CI fails if it is out of date). A changed definition is registered as a new
# schema version on the next apply. One that isn't BACKWARD compatible with the latest is stored
# with status FAILURE, yet the apply still reports success: the provider (6.73) doesn't check
# the status, and no data source exposes it (slice 4, ADR 0041). The signs are a plan that keeps
# showing the change and a producer that refuses to start. Producers never register (no
# auto-registration): `sim stream` only looks up the id of the AVAILABLE version matching its
# own definition, so it can't publish a schema this file didn't register, or one the registry
# refused.

locals {
  schema_registry  = "lhs"
  kafka_schema_dir = "${local.repo}/contracts/kafka"
}

resource "aws_glue_registry" "lhs" {
  registry_name = local.schema_registry
  description   = "Kafka message schemas of the lakehouse showcase (ADR 0041)"
}

resource "aws_glue_schema" "transactions_v2" {
  schema_name       = "lhs.transactions.v2" # named as its topic, the registry's own default
  registry_arn      = aws_glue_registry.lhs.arn
  data_format       = "AVRO"
  compatibility     = "BACKWARD"
  description       = "Landing rows of expense_product.transactions, replayed by sim stream"
  schema_definition = file("${local.kafka_schema_dir}/lhs.transactions.v2.avsc")
}

# Read access for the producer (find its version's id) and the streaming job (writer schemas).
data "aws_iam_policy_document" "schema_read" {
  statement {
    sid    = "ReadKafkaSchemas"
    effect = "Allow"
    actions = [
      "glue:GetSchemaByDefinition",
      "glue:GetSchemaVersion",
      "glue:ListSchemaVersions",
    ]
    resources = [aws_glue_registry.lhs.arn, aws_glue_schema.transactions_v2.arn]
  }
}

resource "aws_iam_role_policy" "stream_producer_schemas" {
  name   = "kafka-schemas"
  role   = aws_iam_role.stream_producer.id
  policy = data.aws_iam_policy_document.schema_read.json
}

resource "aws_iam_role_policy" "stream_glue_schemas" {
  name   = "kafka-schemas"
  role   = aws_iam_role.stream_glue.id
  policy = data.aws_iam_policy_document.schema_read.json
}
