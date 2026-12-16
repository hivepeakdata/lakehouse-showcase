"""`gcp check` (D6) and `gcp refuse` (the schema at the door), phase 5 slice 1."""

from __future__ import annotations

import os
from datetime import date

import typer
from expense_sim import avro
from expense_sim import stream as streaming
from expense_sim.config import load_spec

from lhs_gcp import bigquery, compare, probe

app = typer.Typer(no_args_is_help=True, help="Phase 5: checks on the GCP ingestion path.")

ProjectOption = typer.Option(
    os.environ.get("LHS_GCP_PROJECT", ""), help="The GCP project (default: $LHS_GCP_PROJECT)"
)


def _need_project(project: str) -> None:
    if not project:
        typer.echo("error: --project (or $LHS_GCP_PROJECT) is required", err=True)
        raise typer.Exit(2)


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
) -> None:
    """Landing == BigQuery, row for row, per replayed day; duplicate deliveries reported."""
    _need_project(project)
    spec = load_spec()
    (platform,) = spec.platforms
    columns = compare.data_columns()
    who = None if impersonate == "none" else impersonate or bigquery.check_account(project)
    bq = bigquery.client(project, who)
    table = bigquery.table_id(project)
    typer.echo(f"gcp check: {table} as {who or 'application-default credentials'}")
    failed = False
    for day in streaming.days_between(from_, to or from_):
        landing_rows = streaming.read_landing_day(landing, platform, day)
        result = compare.compare_day(day, landing_rows, bigquery.read_day(bq, table, day), columns)
        typer.echo(result.summary("bigquery"))
        if result.duplicate_ids:
            typer.echo(f"    duplicate message ids (sample): {', '.join(result.duplicate_ids)}")
        if result.missing_ids:
            typer.echo(f"    missing transaction ids (sample): {', '.join(result.missing_ids)}")
        if result.extra_ids:
            typer.echo(f"    extra transaction ids (sample): {', '.join(result.extra_ids)}")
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
