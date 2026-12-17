"""`gcp check` (D6, ADR 0052); `gcp refuse` (the schema at the door, slice 1);
`gcp dead-letter` and `gcp pipe-refusal` (messages the schema accepts and a warehouse can't
store, slice 2); `gcp stall-drill` (the stall alert's message in flight, slice 3);
`gcp beam-check` (Beam's spend_by_minute on Dataflow against Spark's, slice 5, ADR 0053)."""

from __future__ import annotations

import os
from datetime import date

import typer
from expense_sim import avro
from expense_sim import stream as streaming
from expense_sim.config import load_spec

from lhs_gcp import bigquery, compare, probe, snowflake, spend, stream_tables

app = typer.Typer(no_args_is_help=True, help="Phase 5: checks on the GCP ingestion path.")

ProjectOption = typer.Option(
    os.environ.get("LHS_GCP_PROJECT", ""), help="The GCP project (default: $LHS_GCP_PROJECT)"
)


def _need_project(project: str) -> None:
    if not project:
        typer.echo("error: --project (or $LHS_GCP_PROJECT) is required", err=True)
        raise typer.Exit(2)


SIDES = ("bigquery", "snowflake")


def _report(result: compare.DayCompare, side: str) -> None:
    typer.echo(result.summary(side))
    if result.duplicate_ids:
        typer.echo(f"    duplicate message ids (sample): {', '.join(result.duplicate_ids)}")
    if result.missing_ids:
        typer.echo(f"    missing transaction ids (sample): {', '.join(result.missing_ids)}")
    if result.extra_ids:
        typer.echo(f"    extra transaction ids (sample): {', '.join(result.extra_ids)}")
    for f in result.failed_files:
        days = "unreadable" if f.days is None else ", ".join(sorted(map(str, f.days)))
        typer.echo(f"    refused file {f.name} ({f.status}; days: {days}): {f.error[:300]}")


@app.command()
def check(
    from_: date = typer.Option(..., "--from", help="First replayed landing day"),
    to: date = typer.Option(None, "--to", help="Last replayed landing day (default: --from)"),
    landing: str = typer.Option(
        ..., help="Landing root, s3://lhs-<acct>-landing (read with lhs-showcase-readonly)"
    ),
    project: str = ProjectOption,
    impersonate: str = typer.Option(
        None, help="Service account to read BigQuery as (default: lhs-check; 'none': yourself)"
    ),
    side: list[str] = typer.Option(
        list(SIDES), help="Warehouses to check (default: both; a day passes only with both)"
    ),
    sf_connection: str = typer.Option(
        snowflake.CONNECTION, help="Snowflake connection in ~/.snowflake/connections.toml"
    ),
) -> None:
    """Landing == BigQuery == Snowflake, row for row, per replayed day; duplicates reported."""
    _need_project(project)
    unknown = set(side) - set(SIDES)
    if unknown:
        typer.echo(f"error: unknown --side {sorted(unknown)}; choose from {SIDES}", err=True)
        raise typer.Exit(2)
    spec = load_spec()
    (platform,) = spec.platforms
    columns = compare.data_columns()
    readers = {}
    failed_files: list[compare.FailedFile] = []
    if "bigquery" in side:
        who = None if impersonate == "none" else impersonate or bigquery.check_account(project)
        bq = bigquery.client(project, who)
        table = bigquery.table_id(project)
        typer.echo(f"gcp check: {table} as {who or 'application-default credentials'}")
        readers["bigquery"] = lambda d: bigquery.read_day(bq, table, d)
    if "snowflake" in side:
        sf = snowflake.connect(sf_connection)
        status = snowflake.pipe_status(sf)
        failed_files = snowflake.failed_files(sf)
        typer.echo(
            f"gcp check: {snowflake.TABLE} as {snowflake.ROLE} ({sf_connection}); pipe "
            f"{status.get('executionState')}, {status.get('pendingFileCount', 0)} file(s) "
            f"pending, {len(failed_files)} refused in {snowflake.HISTORY_DAYS} days"
        )
        if status.get("executionState") != "RUNNING":
            typer.echo(f"    pipe is not running: {status}")
        readers["snowflake"] = lambda d: snowflake.read_day(sf, d)
    failed = False
    for day in streaming.days_between(from_, to or from_):
        landing_rows = streaming.read_landing_day(landing, platform, day)
        for name, read in readers.items():
            result = compare.compare_day(day, landing_rows, read(day), columns)
            if name == "snowflake":
                result.failed_files = compare.files_failing(failed_files, day)
            _report(result, name)
            failed |= not result.ok
    if failed:
        raise typer.Exit(1)


@app.command()
def refuse(project: str = ProjectOption) -> None:
    """Publish messages that break the contract; pass only if Pub/Sub refuses every one."""
    _need_project(project)
    from google.cloud import pubsub_v1

    spec = load_spec()
    (platform,) = spec.platforms
    results = probe.run(pubsub_v1.PublisherClient(), project, avro.avro_schema_json(spec, platform))
    for r in results:
        typer.echo(f"{r.name}: {'refused' if r.refused else 'ACCEPTED'}  {r.detail}")
    if not all(r.refused for r in results):
        raise typer.Exit(1)


@app.command("dead-letter")
def dead_letter(
    project: str = ProjectOption,
    timeout: float = typer.Option(900, help="Seconds to wait for the dead-letter topic"),
) -> None:
    """Publish a message the schema accepts and BigQuery can't store (nanoseconds in a
    timestamp-micros field); pass only if it reaches lhs-transactions-dead."""
    import uuid

    _need_project(project)
    from google.cloud import pubsub_v1

    spec = load_spec()
    (platform,) = spec.platforms
    probe_id, replay_id = str(uuid.uuid4()), str(uuid.uuid4())  # not data: outside the seeds
    r = probe.dead_letter(
        pubsub_v1.PublisherClient(),
        pubsub_v1.SubscriberClient(),
        project,
        avro.avro_schema_json(spec, platform),
        probe_id,
        replay_id,
        timeout_s=timeout,
        log=typer.echo,
    )
    if not r.found:
        typer.echo(f"NOT dead-lettered within {r.waited_s:.0f} s (published {r.published_id})")
        raise typer.Exit(1)
    typer.echo(f"dead-lettered after {r.waited_s:.0f} s:")
    for k in sorted(r.attributes):
        typer.echo(f"    {k} = {r.attributes[k]}")


@app.command("pipe-refusal")
def pipe_refusal(
    project: str = ProjectOption,
    sf_connection: str = typer.Option(snowflake.CONNECTION, help="Snowflake connection"),
    timeout: float = typer.Option(900, help="Seconds to wait for the pipe's verdict"),
) -> None:
    """Publish a message the schema accepts and Snowflake's table can't hold (10^17 in
    decimal(18,2)); pass only if the pipe refuses its file and gcp check would fail that day,
    and only that day."""
    import time
    import uuid
    from datetime import timedelta

    _need_project(project)
    from google.cloud import pubsub_v1

    spec = load_spec()
    (platform,) = spec.platforms
    probe_id, replay_id = str(uuid.uuid4()), str(uuid.uuid4())
    sent = probe.publish_refusal(
        pubsub_v1.PublisherClient(), project, avro.avro_schema_json(spec, platform),
        probe_id, replay_id,
    )  # fmt: skip
    day = date(1970, 1, 1) + timedelta(days=probe.REFUSAL_DAY)
    typer.echo(f"published {sent} (probe {probe_id}, landing day {day}); waiting for the pipe")
    sf = snowflake.connect(sf_connection)
    start = time.monotonic()
    mine: list[compare.FailedFile] = []
    while not mine and time.monotonic() - start < timeout:
        mine = compare.files_failing(
            [f for f in snowflake.failed_files(sf) if f.days is not None], day
        )
        if not mine:
            time.sleep(20)
    if not mine:
        typer.echo(f"NOT refused within {time.monotonic() - start:.0f} s")
        raise typer.Exit(1)
    for f in mine:
        typer.echo(f"refused after {time.monotonic() - start:.0f} s: {f.name} ({f.status})")
        typer.echo(f"    {f.error}")
    # "Only that day", directly: the file was read, and the days its rows hold are exactly the
    # probe's. A file holding another day too would fail that day as well.
    exact = compare.only_days(mine, {day})
    held = ", ".join(sorted({str(d) for f in mine for d in (f.days or ())})) or "unreadable"
    typer.echo(
        f"the refused file holds landing days: {held}; exactly {day}: {'yes' if exact else 'NO'}"
    )
    if not exact:
        raise typer.Exit(1)


@app.command("stall-drill")
def stall_drill(
    project: str = ProjectOption,
    sf_connection: str = typer.Option(snowflake.CONNECTION, help="Snowflake connection"),
    timeout: float = typer.Option(7200, help="Seconds to wait for both warehouses"),
) -> None:
    """Publish one valid message on landing day 2000-01-03 and wait until BigQuery and Snowflake
    both hold it. Run it while the Cloud Storage subscription is stalled (drill_stall_gcs):
    BigQuery gets it at once, Snowflake only once the grant is back. Passes only when both do."""
    import uuid

    _need_project(project)
    from google.cloud import bigquery as bq_api
    from google.cloud import pubsub_v1

    spec = load_spec()
    (platform,) = spec.platforms
    probe_id, replay_id = str(uuid.uuid4()), str(uuid.uuid4())
    sent = probe.publish_stall(
        pubsub_v1.PublisherClient(), project, avro.avro_schema_json(spec, platform),
        probe_id, replay_id,
    )  # fmt: skip
    typer.echo(f"published {sent} (probe {probe_id}, landing day 2000-01-03)")
    bq = bigquery.client(project, bigquery.check_account(project))
    table = bigquery.table_id(project)
    sf = snowflake.connect(sf_connection)

    def in_bigquery() -> bool:
        job = bq.query(
            f"SELECT COUNT(*) AS n FROM `{table}` WHERE id = @id",
            job_config=bq_api.QueryJobConfig(
                query_parameters=[bq_api.ScalarQueryParameter("id", "STRING", probe_id)]
            ),
        )
        return next(iter(job.result())).n > 0

    def in_snowflake() -> bool:
        with sf.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {snowflake.TABLE} WHERE id = %s", (probe_id,))
            return cur.fetchone()[0] > 0

    arrived = probe.wait_for(
        {"bigquery": in_bigquery, "snowflake": in_snowflake},
        timeout,
        every={"snowflake": probe.SNOWFLAKE_EVERY},
        log=typer.echo,
    )
    missing = [side for side, s in arrived.items() if s is None]
    if missing:
        typer.echo(f"NOT arrived within {timeout:.0f} s: {', '.join(missing)}")
        raise typer.Exit(1)


@app.command("beam-check")
def beam_check(
    job: str = typer.Option(..., help="The Dataflow job name (scripts/beam_window.sh prints it)"),
    day: date = typer.Option(..., help="The landing day replayed into the job's window"),
    landing: str = typer.Option(
        ..., help="Landing root, s3://lhs-<acct>-landing (read with lhs-showcase-readonly)"
    ),
    project: str = ProjectOption,
    impersonate: str = typer.Option(
        None, help="Service account to read BigQuery as (default: lhs-check; 'none': yourself)"
    ),
    region: str = typer.Option(stream_tables.REGION, help="AWS region of the Glue catalog"),
) -> None:
    """Beam's spend_by_minute (one job) == the rule on landing == Spark's spend_by_minute."""
    _need_project(project)
    spec = load_spec()
    (platform,) = spec.platforms
    who = None if impersonate == "none" else impersonate or bigquery.check_account(project)
    bq = bigquery.client(project, who)
    table = bigquery.spend_table_id(project)
    typer.echo(f"gcp beam-check: {table} as {who or 'application-default credentials'}")
    rows = bigquery.read_spend(bq, table, job)
    landing_rows = streaming.read_landing_day(landing, platform, day)
    spark_rows, events, watermark = stream_tables.read(stream_tables.catalog(region), day)
    result = spend.check(day, job, rows, landing_rows, spark_rows, events, watermark)
    for line in result.summary():
        typer.echo(line)
    if not result.ok:
        raise typer.Exit(1)
