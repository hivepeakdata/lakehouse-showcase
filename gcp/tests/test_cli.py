"""`gcp check` end to end with BigQuery and landing replaced by local frames."""

from __future__ import annotations

import polars as pl
from expense_sim import stream as streaming
from typer.testing import CliRunner

from lhs_gcp import bigquery, cli, compare, snowflake

from .test_compare import DAY, as_bigquery, as_snowflake, landing


def run_check(
    monkeypatch,
    warehouse: pl.DataFrame,
    impersonate: list[str | None],
    sf: pl.DataFrame | None = None,
    refused: list[compare.FailedFile] | None = None,
    extra_args: list[str] | None = None,
):
    day = landing()
    monkeypatch.setattr(streaming, "read_landing_day", lambda *_a: day)
    monkeypatch.setattr(bigquery, "client", lambda _p, who: impersonate.append(who) or object())
    monkeypatch.setattr(bigquery, "read_day", lambda *_a: warehouse)
    monkeypatch.setattr(snowflake, "connect", lambda _c: object())
    monkeypatch.setattr(
        snowflake, "pipe_status", lambda _c: {"executionState": "RUNNING", "pendingFileCount": 0}
    )
    monkeypatch.setattr(snowflake, "failed_files", lambda _c: refused or [])
    monkeypatch.setattr(snowflake, "read_day", lambda *_a: as_snowflake(day) if sf is None else sf)
    args = ["check", "--from", str(DAY), "--landing", "s3://b", "--project", "p"]
    return CliRunner().invoke(cli.app, args + (extra_args or [])), day


def test_check_passes_and_reads_as_lhs_check(monkeypatch):
    who: list[str | None] = []
    result, _ = run_check(monkeypatch, as_bigquery(landing()), who)
    assert result.exit_code == 0, result.output
    assert who == ["lhs-check@p.iam.gserviceaccount.com"]
    assert "2026-10-15 bigquery: ok" in result.output
    assert "2026-10-15 snowflake: ok" in result.output


def test_a_day_passes_only_when_both_warehouses_pass(monkeypatch):
    result, _ = run_check(
        monkeypatch, as_bigquery(landing()), [], sf=as_snowflake(landing()).head(3)
    )
    assert result.exit_code == 1
    assert "bigquery: ok" in result.output and "snowflake: FAIL" in result.output


def test_a_refused_file_fails_the_days_it_held_and_only_those(monkeypatch):
    other = compare.FailedFile(
        "f1.avro", "Load failed", "out of range", frozenset({DAY.replace(year=2000)})
    )
    result, _ = run_check(monkeypatch, as_bigquery(landing()), [], refused=[other])
    assert result.exit_code == 0, result.output
    mine = compare.FailedFile("f2.avro", "Load failed", "out of range", frozenset({DAY}))
    result, _ = run_check(monkeypatch, as_bigquery(landing()), [], refused=[other, mine])
    assert result.exit_code == 1
    assert (
        "1 file(s) refused by the pipe" in result.output and "refused file f2.avro" in result.output
    )


def test_an_unreadable_refused_file_fails_every_day(monkeypatch):
    gone = compare.FailedFile("f3.avro", "Load failed", "x", None)
    result, _ = run_check(monkeypatch, as_bigquery(landing()), [], refused=[gone])
    assert result.exit_code == 1 and "days: unreadable" in result.output


def test_side_bigquery_alone_skips_snowflake(monkeypatch):
    result, _ = run_check(
        monkeypatch,
        as_bigquery(landing()),
        [],
        sf=landing().head(0),
        extra_args=["--side", "bigquery"],
    )
    assert result.exit_code == 0, result.output
    assert "snowflake" not in result.output


def test_check_fails_on_a_missing_row(monkeypatch):
    result, _ = run_check(monkeypatch, as_bigquery(landing()).head(2), [])
    assert result.exit_code == 1
    assert "FAIL" in result.output and "missing transaction ids" in result.output


def test_commands_need_a_project(monkeypatch):
    monkeypatch.delenv("LHS_GCP_PROJECT", raising=False)
    args = ["check", "--from", str(DAY), "--landing", "s3://b", "--project", ""]
    assert CliRunner().invoke(cli.app, args).exit_code == 2
    assert CliRunner().invoke(cli.app, ["refuse", "--project", ""]).exit_code == 2
