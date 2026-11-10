"""Slice 1 tests: merchants, business_entities, accounts (creation only).

Invariants covered here (docs/simulator-design.md): 1 (unique primary keys), 2 (foreign keys
resolve) and 10 (determinism). Later invariants arrive with their slices. Rules in the spec that
concern tables or behavior not built yet (transaction popularity, lifecycles, child activity)
are tested in the slice that builds them.
"""

from __future__ import annotations

import copy
import hashlib
import re
import uuid
from datetime import date
from pathlib import Path

import polars as pl
import pytest
import yaml

from expense_sim.config import DEFAULT_SPEC_PATH, Spec
from expense_sim.emit import polars_dtype
from tests.conftest import PLATFORM, do_run

BUILT = ["merchants", "business_entities", "accounts"]


# --- invariants -------------------------------------------------------------------------------


@pytest.mark.parametrize("table", BUILT)
def test_inv1_primary_keys_unique(run, table):
    pk = run.spec.platforms[PLATFORM].table(table).primary_key
    df = run.final_state(table)
    assert df.height > 0
    assert df[pk].n_unique() == df.height
    assert df[pk].null_count() == 0


def test_inv2_every_foreign_key_resolves(run):
    platform = run.spec.platforms[PLATFORM]
    checked = 0
    for name in BUILT:
        for col in platform.table(name).columns:
            if col.references is None:
                continue
            parent = run.final_state(col.references.table)[col.references.column]
            child = run.final_state(name)[col.name].drop_nulls()
            assert child.is_in(parent.implode()).all(), f"{name}.{col.name} has dangling values"
            checked += 1
    assert checked >= 1  # accounts.business_entity_id


def test_inv10_same_seed_same_as_of_is_byte_identical(tmp_path):
    a = do_run(tmp_path / "a", as_of=date(2021, 12, 31), scale=0.05)
    b = do_run(tmp_path / "b", as_of=date(2021, 12, 31), scale=0.05)
    assert _digests(a.truth) == _digests(b.truth)
    assert _digests(a.landing) == _digests(b.landing)
    assert len(_digests(a.truth)) > 100


def test_inv10_different_seed_differs(tmp_path):
    a = do_run(tmp_path / "a", as_of=date(2020, 12, 31), scale=0.05, seed=1)
    b = do_run(tmp_path / "b", as_of=date(2020, 12, 31), scale=0.05, seed=2)
    assert _digests(a.truth) != _digests(b.truth)


def test_extending_as_of_does_not_change_earlier_days(tmp_path):
    """Keyed per-(table, day) randomness: a longer run must reproduce the shorter run exactly.

    This is the property slice 5 (`day` command == backfill) relies on.
    """
    short = do_run(tmp_path / "short", as_of=date(2021, 6, 30), scale=0.05)
    long = do_run(tmp_path / "long", as_of=date(2021, 9, 30), scale=0.05)
    short_files = _digests(short.truth)
    long_files = _digests(long.truth)
    assert short_files
    assert {k: v for k, v in long_files.items() if k in short_files} == short_files


def _digests(root: Path) -> dict[str, str]:
    return {
        str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(root.rglob("*.parquet"))
    }


# --- output layout and schema -------------------------------------------------------------------


def test_files_are_partitioned_by_day_and_landing_matches_truth_until_corruption(run):
    for table in BUILT:
        files = sorted((run.truth / PLATFORM / table).glob("dt=*/part-*.parquet"))
        assert files
        for f in files:
            assert re.fullmatch(r"dt=\d{4}-\d{2}-\d{2}", f.parent.name)
            assert re.fullmatch(r"part-\d{5}\.parquet", f.name)
        assert run.read(table, "landing").equals(run.read(table, "truth"))


def test_schema_matches_spec_including_metadata(run):
    platform = run.spec.platforms[PLATFORM]
    meta = run.spec.output.metadata_columns
    for name in BUILT:
        table = platform.table(name)
        df = run.read(name)
        expected = [*(c.name for c in table.columns), *(c.name for c in meta)]
        assert df.columns == expected
        for c in [*table.columns, *meta]:
            assert df.schema[c.name] == polars_dtype(c.data_type), (name, c.name)


def test_metadata_columns(run):
    for name in BUILT:
        df = run.read(name).with_columns(
            dt=pl.col("_batch_id").str.extract(r"(\d{8})$").str.to_date("%Y%m%d")
        )
        assert (df["_op"] == "insert").all()
        assert (df["_batch_id"].str.starts_with(f"{PLATFORM}-{name}-")).all()
        # Extracted after the simulated day ends, within the jitter window.
        lag = (df["_extracted_at"].dt.date() - df["dt"]).dt.total_days()
        assert (lag == 1).all()
        # One extract time per daily batch.
        assert (
            df.group_by("_batch_id").agg(pl.col("_extracted_at").n_unique())["_extracted_at"].max()
            == 1
        )


def test_non_nullable_columns_have_no_nulls_and_nullable_ones_only_where_declared(run):
    platform = run.spec.platforms[PLATFORM]
    for name in BUILT:
        df = run.read(name)
        for c in platform.table(name).columns:
            if not c.nullable:
                assert df[c.name].null_count() == 0, (name, c.name)


# --- merchants ----------------------------------------------------------------------------------


def test_merchants_are_unscaled_and_follow_spec(run):
    table = run.spec.platforms[PLATFORM].table("merchants")
    df = run.read("merchants")
    assert df.height == table.volume.base_rows  # scale 0.01 does not shrink merchants
    assert all(uuid.UUID(s).version == 4 for s in df["id"].head(200))
    assert df["mcc"].str.contains(r"^[0-9]{4}$").all()
    for col in ("category", "country"):
        dist = table.column(col).distribution
        share = df[col].value_counts().with_columns(share=pl.col("count") / df.height)
        for row in share.iter_rows(named=True):
            if row[col] in dist:
                assert abs(row["share"] - dist[row[col]]) < 0.03, (col, row)
    assert df["country"].n_unique() > len(
        [k for k in table.column("country").distribution if k != "other"]
    )  # the 'other' bucket resolves to real country codes
    assert not (df["country"] == "other").any()
    assert {"Amazon Web Services", "Uber", "Delta Air Lines"} <= set(df["name"])
    assert (df["created_at"].dt.date() < run.spec.defaults.start_date).all()
    assert {p.parent.name for p in (run.truth / PLATFORM / "merchants").glob("dt=*/*.parquet")} == {
        f"dt={run.spec.defaults.start_date}"
    }


def test_merchant_mcc_is_consistent_with_category(run):
    from expense_sim.pools import CATEGORY_MCCS, KNOWN_MERCHANTS

    assert set(CATEGORY_MCCS) >= set(
        run.spec.platforms[PLATFORM].table("merchants").column("category").distribution
    )
    df = run.read("merchants")
    known = {name: mcc for name, _, mcc in KNOWN_MERCHANTS}
    tail = df.filter(~pl.col("name").is_in(list(known)))
    bad = [
        (c, m)
        for c, m in tail.select("category", "mcc").unique().iter_rows()
        if m not in CATEGORY_MCCS[c]
    ]
    assert not bad


# --- business_entities --------------------------------------------------------------------------


def test_entity_volume_near_spec_target(run):
    base = run.spec.platforms[PLATFORM].table("business_entities").volume.base_rows
    n = run.read("business_entities").height
    expected = base * 0.01
    assert abs(n - expected) < 4 * expected**0.5 + 5  # Poisson noise, ~4 sigma


def test_entity_columns_follow_spec(run):
    table = run.spec.platforms[PLATFORM].table("business_entities")
    df = run.read("business_entities")
    assert df["tax_id"].str.contains(r"^[0-9]{2}-[0-9]{7}$").all()
    assert df["tax_id"].n_unique() == df.height
    assert df["duns_number"].drop_nulls().str.contains(r"^[0-9]{9}$").all()
    assert (
        abs(df["duns_number"].null_count() / df.height - table.column("duns_number").null_rate)
        < 0.15
    )
    assert df["legal_name"].str.contains(r", (LLC|Inc\.|Corp\.|L\.P\.|PLLC)$").all()
    assert set(df["industry_naics"]) <= set(table.column("industry_naics").distribution)
    assert set(df["employee_count_band"]) <= set(table.column("employee_count_band").distribution)
    assert df["state"].str.contains(r"^[A-Z]{2}$").all()
    assert (df["formed_date"] >= date(1990, 1, 1)).all()


def test_entity_formed_before_first_account(run):
    first = run.read("accounts").group_by("business_entity_id").agg(pl.col("created_at").min())
    df = run.read("business_entities").join(first, left_on="id", right_on="business_entity_id")
    assert df.height == run.read("business_entities").height  # every entity has an account
    assert (df["formed_date"] < df["created_at"].dt.date()).all()


# --- accounts -----------------------------------------------------------------------------------


def test_accounts_created_with_their_entity_and_active(run):
    accounts = run.read("accounts")
    assert (accounts["status"] == "active").all()
    assert (accounts["status_changed_at"] == accounts["created_at"]).all()
    assert (accounts["updated_at"] == accounts["created_at"]).all()
    assert accounts["closed_at"].null_count() == accounts.height
    # The day partition is the creation day.
    by_batch = accounts.with_columns(
        dt=pl.col("_batch_id").str.extract(r"(\d{8})$").str.to_date("%Y%m%d")
    )
    assert (by_batch["dt"] == by_batch["created_at"].dt.date()).all()
    assert (accounts["name"].str.len_chars() > 0).all()


def test_credit_limit_distribution(run):
    dist = run.spec.platforms[PLATFORM].table("accounts").column("credit_limit").distribution
    limits = run.read("accounts")["credit_limit"].cast(pl.Float64)
    assert limits.min() >= dist.min and limits.max() <= dist.max
    assert (limits % dist.round_to == 0).all()
    assert abs(limits.median() - dist.median) < 0.3 * dist.median


def test_signups_grow_over_time(run):
    start, as_of = run.spec.defaults.start_date, date(2026, 11, 1)
    mid = start + (as_of - start) / 2
    created = run.read("accounts")["created_at"].dt.date()
    assert (created >= mid).sum() > 2 * (created < mid).sum()
    per_year = created.dt.year().value_counts().sort("created_at")
    assert per_year["count"][-2] > per_year["count"][0]  # 2025 vs 2020


def _two_account_spec() -> Spec:
    raw = yaml.safe_load(DEFAULT_SPEC_PATH.read_text(encoding="utf-8"))
    raw = copy.deepcopy(raw)
    accounts = next(t for t in raw["platforms"][PLATFORM]["tables"] if t["name"] == "accounts")
    accounts["volume"]["per_parent"]["distribution"] = {1: 0.5, 2: 0.5}
    return Spec.model_validate(raw)


def test_additional_accounts_appear_after_the_configured_delay(tmp_path):
    spec = _two_account_spec()
    run = do_run(tmp_path, as_of=date(2026, 11, 1), scale=0.02, spec=spec)
    accounts = run.read("accounts").sort("created_at")
    per_entity = accounts.group_by("business_entity_id").agg(
        pl.len().alias("n"),
        pl.col("created_at").min().alias("first"),
        pl.col("created_at").max().alias("last"),
    )
    assert per_entity["n"].max() == 2
    two = per_entity.filter(pl.col("n") == 2)
    assert two.height > 10
    delay = spec.platforms[PLATFORM].table("accounts").volume.per_parent.delay_days
    gap_days = (two["last"] - two["first"]).dt.total_days()
    assert gap_days.min() >= delay.min - 1
    assert gap_days.max() <= delay.max + 1
    # Entities whose extra account would land after as_of have just one account, never a late one.
    assert accounts["created_at"].dt.date().max() <= date(2026, 11, 1)
    # Extra accounts keep ids unique and carry a distinguishing name tag.
    assert accounts["id"].n_unique() == accounts.height
