"""Glue entry point for the streaming job (ADR 0031): the only file that knows about Glue and
Kafka's options.

Terraform uploads this script and a zip of `lhs_bronze` and `lhs_stream` (`--extra-py-files`),
the Kafka and MSK IAM jars (`--extra-jars`, spark/scripts/fetch_stream_jars.sh), and sets the
Iceberg catalog `lhs` (Glue Data Catalog, S3FileIO) through the job's `--conf`. The job code is
the same `lhs_stream.job.start` the local tests run with a file source instead of Kafka.

Job arguments (Terraform's defaults, terraform/lakehouse/streaming.tf):
  --run-mode      stream (default) | check | maintain
  --bootstrap     MSK Serverless SASL/IAM bootstrap address ("none" when no window is open)
  --topic         lhs.transactions.v2 (Avro, ADR 0041); lhs.transactions.v1 is phase 2's JSON
  --value-format  avro (default) | json: how the value is encoded. Avro writer schemas come
                  from the Glue Schema Registry (registry lhs, schema named as the topic)
  --checkpoint    s3://lhs-<acct>-ops/streaming/checkpoints/lhs_stream
  --group-prefix  lhs-stream (consumer groups the role may use)
  --spec          s3://lhs-<acct>-ops/jobs/.../platforms.yml     --platform  expense_product
  --region        us-west-2
  --days          check only: YYYY-MM-DD[,YYYY-MM-DD...] or FIRST:LAST
  --stop-when-idle  stream only: seconds without new events, after the first, before the query
                  stops itself and the run ends SUCCEEDED (lhs_stream_window); 0 = never (default)
  maintain only (lhs_stream.maintenance; defaults as bronze's):
  --snapshot-days 7   --orphan-days 3 (at least 1)   --verify changed|full
  --JOB_RUN_ID    added by Glue; stamped on rows as `_run_id`

The stream runs until the job is stopped (`aws glue batch-stop-job-run`), its timeout, or, with
--stop-when-idle, until the replay has drained. The
topic must exist before it starts (`stream_produce.sh create-topic`; slice 1's finding).
`--run-mode maintain` compacts, expires and removes orphans in both tables, keeping the newest
watermark snapshot (ADR 0034); the job's one-run limit keeps it from overlapping a stream run.
This is also the only place the maintenance reads the clock.
"""

from __future__ import annotations

import argparse
import sys
import time
from datetime import UTC, date, datetime

from pyspark.sql import SparkSession

from lhs_bronze.spec import load_spec
from lhs_stream.cli import days_from, run_checks
from lhs_stream.job import run_until_idle, start
from lhs_stream.maintenance import Policy, run_maintenance
from lhs_stream.registry import writer_schemas
from lhs_stream.values import AvroValues, JsonValues, ValueDecoder

CATALOG = "lhs"  # configured by the job's --conf (terraform/lakehouse/streaming.tf)

# Spark's Kafka source with the MSK IAM library (slice 1: the gate's working options).
IAM_OPTIONS = {
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "AWS_MSK_IAM",
    "kafka.sasl.jaas.config": "software.amazon.msk.auth.iam.IAMLoginModule required;",
    "kafka.sasl.client.callback.handler.class": (
        "software.amazon.msk.auth.iam.IAMClientCallbackHandler"
    ),
}


def parse_days(text: str) -> list[date]:
    if ":" in text:
        first, last = (date.fromisoformat(t) for t in text.split(":", 1))
        return days_from(None, first, last)
    return days_from([date.fromisoformat(t) for t in text.split(",") if t], None, None)


def main(argv: list[str]) -> None:
    p = argparse.ArgumentParser(prog="stream_entry")
    p.add_argument("--run-mode", choices=["stream", "check", "maintain"], default="stream")
    p.add_argument("--bootstrap", default="none")
    p.add_argument("--topic", default="lhs.transactions.v2")
    p.add_argument("--value-format", choices=["avro", "json"], default="avro")
    p.add_argument("--checkpoint")
    p.add_argument("--group-prefix", default="lhs-stream")
    p.add_argument("--spec", required=True)
    p.add_argument("--platform", default="expense_product")
    p.add_argument("--region", required=True)
    p.add_argument("--days", default="")
    p.add_argument("--stop-when-idle", type=float, default=0)
    p.add_argument("--snapshot-days", type=int, default=Policy.snapshot_days)
    p.add_argument("--orphan-days", type=int, default=Policy.orphan_days)
    p.add_argument("--verify", choices=["changed", "full"], default=Policy.verify)
    p.add_argument("--JOB_RUN_ID", default="unknown")
    # Glue adds its own arguments (--JOB_NAME, --TempDir, ...); ignore what isn't ours.
    args, _ = p.parse_known_args(argv)

    spark = SparkSession.builder.getOrCreate()
    spec = load_spec(args.spec, args.platform, region=args.region)

    if args.run_mode == "check":
        days = parse_days(args.days)
        if not days:
            p.error("--run-mode check needs --days")
        if not run_checks(spark, CATALOG, spec, days):
            sys.exit(1)
        return

    if args.run_mode == "maintain":
        policy = Policy(args.snapshot_days, args.orphan_days, args.verify)
        print(f"lhs_stream maintenance {policy}", flush=True)
        began = time.perf_counter()
        for result in run_maintenance(spark, CATALOG, datetime.now(UTC), policy):
            print(f"lhs_stream maintenance {result.summary()}", flush=True)
        print(f"lhs_stream maintenance both tables {time.perf_counter() - began:.1f} s", flush=True)
        return

    if args.bootstrap == "none":
        p.error("no streaming window is open (--bootstrap none): set streaming_enabled = true")
    if not args.checkpoint:
        p.error("--run-mode stream needs --checkpoint")
    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("groupIdPrefix", args.group_prefix)
        .options(**IAM_OPTIONS)
        .load()
    )
    values: ValueDecoder = JsonValues()
    if args.value_format == "avro":
        writers, reader = writer_schemas(args.topic, args.region)
        values = AvroValues(writers, reader)
        ids = ", ".join(str(v) for v in writers)
        print(f"lhs_stream: Avro writer schema version(s) {ids}", flush=True)
    query, writer = start(
        spark, source, CATALOG, spec, args.checkpoint, args.JOB_RUN_ID, values=values
    )
    print(f"lhs_stream: {args.topic} -> {CATALOG}.lhs_stream, query {query.id}", flush=True)
    if args.stop_when_idle > 0:
        run_until_idle(query, writer, args.stop_when_idle)
    else:
        query.awaitTermination()


if __name__ == "__main__":
    main(sys.argv[1:])
