"""BigQuery's side of `gcp check` (D6): the day's rows of `lhs_gcp.transactions_raw`, read-only.

The check runs as `lhs-check`, a service account that can read `lhs_gcp` and run query jobs and
nothing else (terraform/gcp/iam.tf). It has no key: the owner's application-default credentials
impersonate it for short-lived tokens, so the check can't write even though the owner can (D2).
"""

from __future__ import annotations

from datetime import date

import polars as pl

from lhs_gcp.compare import REPLAY

LOCATION = "us-west1"
DATASET, TABLE = "lhs_gcp", "transactions_raw"
CHECK_ACCOUNT = "lhs-check"
SCOPES = ["https://www.googleapis.com/auth/cloud-platform"]


def check_account(project: str) -> str:
    return f"{CHECK_ACCOUNT}@{project}.iam.gserviceaccount.com"


def table_id(project: str) -> str:
    return f"{project}.{DATASET}.{TABLE}"


def client(project: str, impersonate: str | None):  # -> google.cloud.bigquery.Client
    import google.auth
    from google.auth import impersonated_credentials
    from google.cloud import bigquery

    creds, _ = google.auth.default(scopes=SCOPES)
    if impersonate:
        creds = impersonated_credentials.Credentials(
            source_credentials=creds,
            target_principal=impersonate,
            target_scopes=SCOPES,
            lifetime=900,
        )
    return bigquery.Client(project=project, credentials=creds, location=LOCATION)


def read_day(bq, table: str, day: date) -> pl.DataFrame:
    """Every row published for landing day `day`, duplicates included.

    The day is the message's own `_landing_date`, not Pub/Sub's publish time: a replay publishes
    old days today. Of `attributes` (JSON) only `replay_id` is read, as `_replay_id`: with
    `_event_seq` it names the message across publisher retries (compare.dedupe_messages).
    Rows published before replay_id existed have it null.
    """
    from google.cloud import bigquery

    job = bq.query(
        f"SELECT * EXCEPT (attributes), JSON_VALUE(attributes, '$.replay_id') AS {REPLAY} "
        f"FROM `{table}` WHERE _landing_date = @day",
        job_config=bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("day", "DATE", day)]
        ),
    )
    # No Storage Read API client: lhs-check holds jobUser and dataViewer only, and at a few
    # thousand rows a day the REST download is enough.
    return pl.from_arrow(job.result().to_arrow(create_bqstorage_client=False))


SPEND_TABLE = "spend_by_minute"  # slice 5: Beam's output (ADR 0053)


def spend_table_id(project: str) -> str:
    return f"{project}.{DATASET}.{SPEND_TABLE}"


def read_spend(bq, table: str, job: str) -> pl.DataFrame:
    """Every pane row one Dataflow job wrote to `lhs_gcp.spend_by_minute`."""
    from google.cloud import bigquery

    result = bq.query(
        f"SELECT * EXCEPT (_written_at) FROM `{table}` WHERE _job_name = @job",
        job_config=bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("job", "STRING", job)]
        ),
    ).result()
    return pl.from_arrow(result.to_arrow(create_bqstorage_client=False))
