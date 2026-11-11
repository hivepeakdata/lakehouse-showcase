"""Command-line entry point: `sim validate`, `sim backfill`, `sim day`."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import typer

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
            typer.echo(f"  {t.name:<26} {len(t.columns):>2} cols   depends on: {deps}")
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
