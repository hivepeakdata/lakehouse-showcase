"""Glue streaming job for slice 1, the gate (docs/streaming-design.md, slice 1; ADR 0031).

Proves the parts only AWS can test: Spark's own Kafka source and the MSK IAM auth jar on Glue
6.0, reaching MSK Serverless from a Glue VPC connection with no NAT (ADR 0032), and appending to
an Iceberg table in the Glue catalog with a checkpoint in S3. It is not the slice 3 job: no
schema from the spec, no foreachBatch, no aggregate. Kept for the record once `lhs_stream`
replaces it, like airflow/gate/.

Job arguments (Terraform's defaults, terraform/lakehouse/streaming.tf):
  --bootstrap     MSK Serverless SASL/IAM bootstrap address
  --topic         lhs.gate.v1
  --table         lhs.lhs_stream.gate_events (catalog `lhs`, set by the job's --conf)
  --checkpoint    s3://lhs-<acct>-ops/streaming/checkpoints/gate
  --group-prefix  lhs-stream (consumer groups the role may use)
  --JOB_RUN_ID    added by Glue; stamped on rows as `_run_id`

The query runs until the job is stopped (`aws glue batch-stop-job-run`) or its timeout.
"""

from __future__ import annotations

import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

# The gate producer's message (scripts/stream_gate_produce.py).
VALUE_SCHEMA = StructType(
    [
        StructField("seq", LongType()),
        StructField("sent_at", StringType()),
        StructField("note", StringType()),
    ]
)

IAM_OPTIONS = {
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "AWS_MSK_IAM",
    "kafka.sasl.jaas.config": "software.amazon.msk.auth.iam.IAMLoginModule required;",
    "kafka.sasl.client.callback.handler.class": (
        "software.amazon.msk.auth.iam.IAMClientCallbackHandler"
    ),
}


def main(argv: list[str]) -> None:
    p = argparse.ArgumentParser(prog="stream_gate")
    p.add_argument("--bootstrap", required=True)
    p.add_argument("--topic", required=True)
    p.add_argument("--table", required=True)
    p.add_argument("--checkpoint", required=True)
    p.add_argument("--group-prefix", required=True)
    p.add_argument("--JOB_RUN_ID", default="unknown")
    args, _ = p.parse_known_args(argv)
    if args.bootstrap == "none":
        p.error("no streaming window is open (--bootstrap none): set streaming_enabled = true")

    spark = SparkSession.builder.getOrCreate()
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {args.table} (
            seq BIGINT, sent_at STRING, note STRING,
            _topic STRING, _partition INT, _offset BIGINT, _kafka_ts TIMESTAMP,
            _ingested_at TIMESTAMP, _run_id STRING
        ) USING iceberg
        TBLPROPERTIES ('format-version' = '2')
        """
    )

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("groupIdPrefix", args.group_prefix)
        .options(**IAM_OPTIONS)
        .load()
    )
    rows = raw.select(
        F.from_json(F.col("value").cast("string"), VALUE_SCHEMA).alias("v"),
        F.col("topic").alias("_topic"),
        F.col("partition").alias("_partition"),
        F.col("offset").alias("_offset"),
        F.col("timestamp").alias("_kafka_ts"),
    ).select(
        "v.*",
        "_topic",
        "_partition",
        "_offset",
        "_kafka_ts",
        F.current_timestamp().alias("_ingested_at"),
        F.lit(args.JOB_RUN_ID).alias("_run_id"),
    )

    query = (
        rows.writeStream.format("iceberg")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .option("checkpointLocation", args.checkpoint)
        .toTable(args.table)
    )
    print(f"stream_gate: {args.topic} -> {args.table}, query {query.id}", flush=True)
    query.awaitTermination()


if __name__ == "__main__":
    main(sys.argv[1:])
