"""Command-line entry point: `sim validate`, `sim backfill`, `sim day`, `sim stream`,
`sim avro-schema`."""

from __future__ import annotations

import os
import uuid
from datetime import date
from pathlib import Path

import typer

from expense_sim import avro
from expense_sim import stream as streaming
from expense_sim.config import DEFAULT_SPEC_PATH, load_spec
from expense_sim.simulate import RunSummary, run_backfill, run_day
from expense_sim.state import StateError

app = typer.Typer(no_args_is_help=True, help="Expense-product data simulator.")

SpecOption = typer.Option(DEFAULT_SPEC_PATH, "--spec", help="Path to platforms.yml")


@app.command()
def validate(spec: Path = SpecOption) -> None:
    """Validate the spec and print a table summary."""
    s = load_spec(spec)
    for name, platform in s.platforms.items():
        typer.echo(f"{name}: {len(platform.tables)} tables")
        for table_name in platform.generation_order:
            t = platform.table(table_name)
            deps = ", ".join(sorted(t.dependencies)) or "-"
            pii = sum(c.pii is not None for c in t.columns)
            typer.echo(
                f"  {t.name:<26} v{t.contract_version:<5} {len(t.columns):>2} cols  "
                f"{pii} pii   depends on: {deps}"
            )
    typer.echo("spec OK")


@app.command()
def backfill(
    start: date = typer.Option(None, help="First simulated day (default: spec start_date)"),
    as_of: date = typer.Option(None, "--as-of", help="Last simulated day (default: today)"),
    scale: float = typer.Option(None, help="Volume multiplier (default: spec scale)"),
    seed: int = typer.Option(None, help="Random seed (default: spec seed)"),
    out: Path = typer.Option(Path("output"), help="Output root; landing files go in <out>/landing"),
    truth: Path = typer.Option(Path("truth"), help="Root for the clean truth files"),
    state: Path | None = typer.Option(
        None, help="Where the last day's state is saved (default: <out>/state)"
    ),
    spec: Path = SpecOption,
) -> None:
    """Run the daily simulation loop from START to AS_OF, writing one batch per day."""
    s = load_spec(spec)
    start_ = start or s.defaults.start_date
    as_of_ = (
        as_of or s.defaults.as_of_date or date.today()
    )  # the only wall-clock use: a CLI default
    scale_ = scale if scale is not None else s.defaults.scale
    seed_ = seed if seed is not None else s.defaults.seed
    for platform in s.platforms:
        typer.echo(f"{platform}: {start_} .. {as_of_}, scale {scale_}, seed {seed_}")
        summary = run_backfill(
            s,
            platform,
            start_,
            as_of_,
            scale_,
            seed_,
            out / "landing",
            truth,
            state_root=state or out / "state",
        )
        _print_summary(summary)


def _print_summary(summary: RunSummary) -> None:
    for table, rows in summary.rows.items():
        typer.echo(f"  {table:<26} {rows:>10,} rows  {summary.files.get(table, 0):>6} files")
    if summary.skipped_tables:
        typer.echo(f"  not built yet: {', '.join(summary.skipped_tables)}")


@app.command()
def day(
    date_: date = typer.Option(..., "--date", help="Simulated day to emit"),
    state: Path | None = typer.Option(
        None, help="Saved state from the previous day (default: <out>/state)"
    ),
    out: Path = typer.Option(Path("output"), help="Output root; landing files go in <out>/landing"),
    truth: Path = typer.Option(Path("truth"), help="Root for the clean truth files"),
    spec: Path = SpecOption,
) -> None:
    """Advance the simulation by one day from saved state (what Airflow calls daily)."""
    s = load_spec(spec)
    for platform in s.platforms:
        typer.echo(f"{platform}: {date_}")
        try:
            summary = run_day(s, platform, date_, state or out / "state", out / "landing", truth)
        except StateError as e:
            typer.echo(f"error: {e}", err=True)
            raise typer.Exit(1) from e
        _print_summary(summary)


@app.command()
def stream(
    from_: date = typer.Option(None, "--from", help="First landing day to replay"),
    to: date = typer.Option(None, "--to", help="Last landing day (default: --from)"),
    landing: str = typer.Option(
        "output/landing", help="Landing root: a local path or s3://bucket or s3://bucket/prefix"
    ),
    speed: float = typer.Option(
        streaming.DEFAULT_SPEED, help="Event-time gaps are divided by this; 0 = no waiting"
    ),
    shuffle_seconds: float = typer.Option(
        0.0, help="Delay a seeded share of events by up to this many event-time seconds"
    ),
    shuffle_share: float = typer.Option(
        streaming.DEFAULT_SHUFFLE_SHARE, help="Share of events --shuffle-seconds delays"
    ),
    seed: int = typer.Option(None, help="Seed for the shuffle (default: spec seed)"),
    value_format: str = typer.Option(
        "avro", "--format", help="avro (lhs.transactions.v2, ADR 0041) or json (v1, ADR 0030)"
    ),
    topic: str = typer.Option(
        None,
        help="Default: lhs.transactions.v2 for avro, v1 for json; lhs-transactions on Pub/Sub",
    ),
    sink_name: str = typer.Option(
        "kafka", "--sink", help="kafka (phase 2, the default) or pubsub (phase 5, Avro only)"
    ),
    project: str = typer.Option(
        os.environ.get("LHS_GCP_PROJECT", ""),
        help="pubsub: the GCP project (default: $LHS_GCP_PROJECT)",
    ),
    schema_version_id: str = typer.Option(
        None,
        help="avro: the registry's schema version id to frame with, instead of looking it up "
        "(a local Kafka run without AWS)",
    ),
    partitions: int = typer.Option(streaming.DEFAULT_PARTITIONS, help="When creating the topic"),
    bootstrap: str = typer.Option(
        os.environ.get("LHS_KAFKA_BOOTSTRAP", ""),
        help="Kafka bootstrap servers (default: $LHS_KAFKA_BOOTSTRAP)",
    ),
    auth: str = typer.Option("iam", help="iam (MSK, OAUTHBEARER) or plaintext (local Kafka)"),
    region: str = typer.Option(os.environ.get("AWS_REGION", "us-west-2")),
    create_only: bool = typer.Option(
        False,
        "--create-only",
        help="Kafka: create the topic if needed; Pub/Sub: check it (Terraform owns it); then exit",
    ),
    spec: Path = SpecOption,
) -> None:
    """Replay landing days of transactions to Kafka or Pub/Sub, in event-time order (ADRs 0030,
    0041; phase 5 D4)."""
    if value_format not in streaming.TOPICS:
        typer.echo("error: --format must be avro or json", err=True)
        raise typer.Exit(2)
    if sink_name not in ("kafka", "pubsub"):
        typer.echo("error: --sink must be kafka or pubsub", err=True)
        raise typer.Exit(2)
    pubsub = sink_name == "pubsub"
    if pubsub:
        # The topic's schema is the Avro contract with BINARY encoding (D4): JSON can't pass it.
        if value_format != "avro":
            typer.echo("error: --sink pubsub publishes Avro only", err=True)
            raise typer.Exit(2)
        if not project:
            typer.echo("error: --sink pubsub needs --project (or $LHS_GCP_PROJECT)", err=True)
            raise typer.Exit(2)
        topic = topic or streaming.PUBSUB_TOPIC
    else:
        topic = topic or streaming.TOPICS[value_format]
        if not bootstrap or bootstrap == "none":
            typer.echo("error: no Kafka bootstrap (is a streaming window open?)", err=True)
            raise typer.Exit(2)
    if from_ is None and not create_only:
        typer.echo("error: --from is required unless --create-only", err=True)
        raise typer.Exit(2)
    if not 0 <= shuffle_share <= 1 or shuffle_seconds < 0 or speed < 0:
        typer.echo(
            "error: need 0 <= --shuffle-share <= 1, --shuffle-seconds >= 0, --speed >= 0", err=True
        )
        raise typer.Exit(2)
    s = load_spec(spec)
    (platform,) = s.platforms  # one platform today; the topic is one table's events
    s.platforms[platform].table(streaming.TABLE)  # fails loudly if the spec loses the table
    # Avro: the registry must hold this exact definition as an AVAILABLE version, before
    # anything else, so `create-topic` already fails on an unregistered or rejected schema
    # (Terraform reports success even when the registry refuses a version; slice 4).
    encoder: streaming.ValueEncoder = streaming.JsonEncoder()
    sink: streaming.Sink
    if pubsub:
        # No registry framing: Pub/Sub checks the plain record against the topic's schema.
        schema_json = avro.avro_schema_json(s, platform)
        encoder = avro.AvroEncoder(schema_json, None)
        # One id per run, on every message: tells a publisher retry from a second replay (D6).
        replay_id = str(uuid.uuid4())
        sink = streaming.PubSubSink(project, schema_json, replay_id)
        typer.echo(f"pubsub: replay_id {replay_id}")
    elif value_format == "avro":
        schema_json = avro.avro_schema_json(s, platform)
        version_id = (
            uuid.UUID(schema_version_id)
            if schema_version_id
            else avro.resolve_version_id(schema_json, region)
        )
        encoder = avro.AvroEncoder(schema_json, version_id)
        typer.echo(f"avro: {avro.REGISTRY}/{avro.SCHEMA_NAME} version {version_id}")
    if not pubsub:
        sink = streaming.KafkaSink(bootstrap, auth, region)
    state = sink.ensure_topic(topic, partitions)
    typer.echo(f"topic {topic}: {state}")
    if create_only:
        return
    days = streaming.days_between(from_, to or from_)
    seed_ = seed if seed is not None else s.defaults.seed
    typer.echo(
        f"replaying {days[0]} .. {days[-1]} from {landing}: speed {speed:g}, "
        f"shuffle {shuffle_seconds:g} s for {shuffle_share:.0%} (seed {seed_})"
    )

    def report(r: streaming.DayResult) -> None:
        note = f"{r.messages:>8,} messages" if r.found else "       no landing folder"
        typer.echo(f"  {r.day} {note}")

    summary = streaming.stream_days(
        sink,
        landing,
        platform,
        days,
        topic=topic,
        seed=seed_,
        speed=speed,
        shuffle_seconds=shuffle_seconds,
        shuffle_share=shuffle_share,
        encoder=encoder,
        on_day=report,
    )
    typer.echo(
        f"stream: {summary.delivered:,}/{summary.messages:,} delivered to {topic} in "
        f"{summary.seconds:.1f} s; {len(summary.failures)} failed, "
        f"{summary.undelivered} undelivered"
    )
    for err in summary.failures[:5]:
        typer.echo(f"  delivery error: {err}", err=True)
    if summary.delivered != summary.messages:
        raise typer.Exit(1)


@app.command("avro-schema")
def avro_schema(
    out: Path = typer.Option(avro.SCHEMA_PATH, help="Where to write the .avsc"),
    check: bool = typer.Option(False, "--check", help="Fail if the file differs; write nothing"),
    spec: Path = SpecOption,
) -> None:
    """Generate the Avro schema of lhs.transactions.v2 from the spec (ADR 0041)."""
    s = load_spec(spec)
    (platform,) = s.platforms
    text = avro.avro_schema_json(s, platform)
    if check:
        if not out.exists() or out.read_text() != text:
            typer.echo(f"{out} is out of date: run `uv run sim avro-schema`", err=True)
            raise typer.Exit(1)
        typer.echo(f"{out}: up to date")
        return
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(text)
    typer.echo(f"wrote {out}")
