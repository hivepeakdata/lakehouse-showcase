"""`gcp check` end to end with BigQuery and landing replaced by local frames."""

from __future__ import annotations

import polars as pl
from expense_sim import stream as streaming
from typer.testing import CliRunner

from lhs_gcp import bigquery, cli

from .test_compare import DAY, as_bigquery, landing


def run_check(monkeypatch, warehouse: pl.DataFrame, impersonate: list[str | None]):
    day = landing()
    monkeypatch.setattr(streaming, "read_landing_day", lambda *_a: day)
    monkeypatch.setattr(bigquery, "client", lambda _p, who: impersonate.append(who) or object())
    monkeypatch.setattr(bigquery, "read_day", lambda *_a: warehouse)
    args = ["check", "--from", str(DAY), "--landing", "s3://b", "--project", "p"]
    return CliRunner().invoke(cli.app, args), day


def test_check_passes_and_reads_as_lhs_check(monkeypatch):
    who: list[str | None] = []
    result, _ = run_check(monkeypatch, as_bigquery(landing()), who)
    assert result.exit_code == 0, result.output
    assert who == ["lhs-check@p.iam.gserviceaccount.com"]
    assert "2026-10-15 bigquery: ok" in result.output


def test_check_fails_on_a_missing_row(monkeypatch):
    result, _ = run_check(monkeypatch, as_bigquery(landing()).head(2), [])
    assert result.exit_code == 1
    assert "FAIL" in result.output and "missing transaction ids" in result.output


def test_commands_need_a_project(monkeypatch):
    monkeypatch.delenv("LHS_GCP_PROJECT", raising=False)
    args = ["check", "--from", str(DAY), "--landing", "s3://b", "--project", ""]
    assert CliRunner().invoke(cli.app, args).exit_code == 2
    assert CliRunner().invoke(cli.app, ["refuse", "--project", ""]).exit_code == 2
