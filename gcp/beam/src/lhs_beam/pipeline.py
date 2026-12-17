"""The Dataflow pipeline (ADR 0053): `lhs-transactions-beam` in, `lhs_gcp.spend_by_minute` out.

`SpendByMinute` (spend.py) is the aggregate; this file is only its I/O, as
`spark/glue/stream_entry.py` is the only Kafka-aware file of the Spark job (ADR 0031):

- **In:** the job's own pull subscription (Terraform's, not a temporary one Beam would create on
  the topic), with `timestamp_attribute="event_time"`: the producer stamps each message with its
  `updated_at` in milliseconds, as Kafka's message timestamp is (ADR 0030). Dataflow then
  computes the watermark from the event times still in the backlog, through a tracking
  subscription it creates and deletes itself (hence the worker's custom role in
  terraform/gcp/beam.tf). Without it the watermark would follow publish time, and a replay of a
  past day would be entirely late.
- **Out:** streaming inserts into the table Terraform made (`CREATE_NEVER`), appended. Each row
  is one pane of one key (spend.py). Not the Storage Write API: in Python it is a cross-language
  transform, launched through a Java expansion service, which is more to install than this
  slice is worth; streaming inserts carry insert ids for BigQuery's best-effort dedup, and
  `gcp beam-check` reports a duplicate pane rather than trusting that (ADR 0052's rule).

Every option the job runs with (project, region, worker account, network, machine) comes from
scripts/beam_window.sh, so this file has no project in it.
"""

from __future__ import annotations

import argparse
import logging

import apache_beam as beam
from apache_beam.io.gcp.bigquery import BigQueryDisposition, WriteToBigQuery
from apache_beam.io.gcp.bigquery_tools import RetryStrategy
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions

from lhs_beam import contract
from lhs_beam.spend import EVENT_TIME_ATTRIBUTE, SpendByMinute


def build(p: beam.Pipeline, subscription: str, table: str, job_name: str, schema_json: str):
    return (
        p
        | "Read"
        >> beam.io.ReadFromPubSub(
            subscription=subscription, timestamp_attribute=EVENT_TIME_ATTRIBUTE
        )
        | "SpendByMinute" >> SpendByMinute(schema_json, job_name)
        | "Write"
        >> WriteToBigQuery(
            table,
            method=WriteToBigQuery.Method.STREAMING_INSERTS,
            create_disposition=BigQueryDisposition.CREATE_NEVER,
            write_disposition=BigQueryDisposition.WRITE_APPEND,
            # A permanent error (a schema mismatch) is logged and dropped, not retried for ever;
            # the check then finds the pane missing.
            insert_retry_strategy=RetryStrategy.RETRY_ON_TRANSIENT_ERROR,
        )
    )


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--subscription", required=True, help="projects/<p>/subscriptions/<s>")
    parser.add_argument("--table", required=True, help="<project>:<dataset>.<table>")
    args, beam_args = parser.parse_known_args(argv)
    options = PipelineOptions(beam_args, save_main_session=False)
    options.view_as(StandardOptions).streaming = True
    job_name = options.get_all_options().get("job_name") or "local"
    p = beam.Pipeline(options=options)
    build(p, args.subscription, args.table, job_name, contract.schema_json())
    result = p.run()
    logging.getLogger(__name__).info("submitted: %s", getattr(result, "job_id", lambda: "")())


if __name__ == "__main__":  # pragma: no cover
    logging.basicConfig(level=logging.INFO)
    main()
