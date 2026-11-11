"""Slice 1 tests: merchants, business_entities, accounts (creation only).

Invariants covered here (docs/simulator-design.md): 1 (unique primary keys), 2 (foreign keys
resolve) and 10 (determinism). Later invariants arrive with their slices. Rules in the spec that
concern tables or behavior not built yet (transaction popularity, lifecycles, child activity)
are tested in the slice that builds them.
"""

from __future__ import annotations

import hashlib
import re
import uuid
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from expense_sim.config import BusinessEntityParams, load_spec
from expense_sim.emit import polars_dtype
from tests.conftest import PLATFORM, cached_run, do_run, modified_spec, two_account_spec
from tests.invariants import assert_primary_keys_valid

BUILT = ["merchants", "business_entities", "accounts"]


# --- invariants -------------------------------------------------------------------------------


@pytest.mark.parametrize("table", BUILT)
def test_inv1_primary_keys_unique(run, table):
    """Checked on the raw emitted rows: `final_state` would hide duplicates by deduplicating."""
    pk = run.spec.platforms[PLATFORM].table(table).primary_key
    assert_primary_keys_valid(run.read(table), pk)
    assert run.final_state(table).height == run.read(table).filter(pl.col("_op") == "insert").height


def test_inv1_check_fails_on_broken_data(run):
    """Guard: the shared check, not a copy of it, must reject each way a key can go wrong."""
    raw = run.read("accounts")
    with pytest.raises(AssertionError, match="inserted more than once"):
        assert_primary_keys_valid(pl.concat([raw, raw.head(1)]), "id")  # duplicate insert
    with pytest.raises(AssertionError, match="no insert"):
        orphan = raw.head(1).with_columns(id=pl.lit("x"), _op=pl.lit("update"))
        assert_primary_keys_valid(pl.concat([raw, orphan]), "id")
    with pytest.raises(AssertionError):
        assert_primary_keys_valid(raw.with_columns(id=pl.lit(None, dtype=pl.String)), "id")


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


def test_inv2_parent_is_emitted_on_or_before_the_childs_day(run):
    """Incremental loads need the parent row to arrive no later than the child that points at it."""
    platform = run.spec.platforms[PLATFORM]
    day = pl.col("_batch_id").str.extract(r"(\d{8})$").str.to_date("%Y%m%d")
    for name in BUILT:
        for col in platform.table(name).columns:
            if col.references is None:
                continue
            ref = col.references
            parent = (
                run.read(ref.table)
                .filter(pl.col("_op") == "insert")
                .select(pl.col(ref.column).alias("_key"), day.alias("parent_day"))
            )
            child = (
                run.read(name)
                .filter(pl.col("_op") == "insert")
                .select(pl.col(col.name).alias("_key"), day.alias("child_day"))
            )
            joined = child.join(parent, on="_key")
            assert joined.height == child.height
            assert (joined["parent_day"] <= joined["child_day"]).all(), f"{name}.{col.name}"


@pytest.mark.parametrize("spec_name", ["default", "two_accounts"])
def test_inv10_same_seed_same_as_of_is_byte_identical(tmp_path, cache, spec_name):
    """A fresh run must match a stored run of the same code (built in this process on a cold
    cache, otherwise in an earlier one, which also catches process-level nondeterminism).

    `two_accounts` makes the cross-day pending-account queue a real part of what must match.
    """
    spec = two_account_spec() if spec_name == "two_accounts" else None
    kw = {"as_of": date(2022, 12, 31), "scale": 0.05, "spec": spec}
    a = cached_run(cache, **kw, name=spec_name)
    b = do_run(tmp_path, **kw)
    assert _digests(a.truth) == _digests(b.truth)
    assert _digests(a.landing) == _digests(b.landing)
    assert len(_digests(a.truth)) > 100
    if spec_name == "two_accounts":
        accounts = a.inserts("accounts")
        assert accounts["business_entity_id"].n_unique() < accounts.height  # extras were created


def test_inv10_different_seed_differs(cache):
    a = cached_run(cache, as_of=date(2020, 12, 31), scale=0.05, seed=1, stop_after="cards")
    b = cached_run(cache, as_of=date(2020, 12, 31), scale=0.05, seed=2, stop_after="cards")
    assert _digests(a.truth) != _digests(b.truth)


@pytest.mark.parametrize("spec_name", ["default", "two_accounts"])
def test_extending_as_of_does_not_change_earlier_days(cache, spec_name):
    """Keyed per-(table, day) randomness: a longer run must reproduce the shorter run exactly.

    This is the property slice 5 (`day` command == backfill) relies on. With `two_accounts`, it
    also covers accounts queued before the shorter run's as_of and created after it.
    """
    spec = two_account_spec() if spec_name == "two_accounts" else None
    kw = {"scale": 0.05, "spec": spec, "name": spec_name}
    short = cached_run(cache, as_of=date(2021, 6, 30), **kw)
    long = cached_run(cache, as_of=date(2021, 9, 30), **kw)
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


def test_files_are_partitioned_by_day(run):
    for table in BUILT:
        files = sorted((run.truth / PLATFORM / table).glob("dt=*/part-*.parquet"))
        assert files
        for f in files:
            assert re.fullmatch(r"dt=\d{4}-\d{2}-\d{2}", f.parent.name)
            assert re.fullmatch(r"part-\d{5}\.parquet", f.name)


def test_landing_matches_truth_when_corruption_is_off(cache):
    spec = load_spec()
    off = spec.model_copy(
        update={"corruption": spec.corruption.model_copy(update={"enabled": False})}
    )
    run = cached_run(cache, spec=off, name="no_corruption", stop_after="accounts")
    for table in BUILT:
        assert not run.read(table).is_empty()
        assert run.read(table, "landing").equals(run.read(table, "truth"))
        for f in (run.truth / PLATFORM / table).glob("dt=*/part-*.parquet"):
            twin = run.landing / f.relative_to(run.truth)
            assert twin.read_bytes() == f.read_bytes()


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
        assert df["_op"].is_in(["insert", "update"]).all()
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

    spec_categories = set(
        run.spec.platforms[PLATFORM].table("merchants").column("category").distribution
    )
    assert set(CATEGORY_MCCS) >= spec_categories
    # An MCC identifies one category, so silver can map MCC -> category through this list.
    owners = [c for c, mccs in CATEGORY_MCCS.items() for _ in mccs]
    all_mccs = [m for mccs in CATEGORY_MCCS.values() for m in mccs]
    assert len(all_mccs) == len(set(all_mccs)), "an MCC is listed under two categories"
    assert len(owners) == len(all_mccs)
    # Seeded merchants must agree with the map too.
    assert [(n, c, m) for n, c, m in KNOWN_MERCHANTS if m not in CATEGORY_MCCS[c]] == []
    # Every emitted merchant row, seeded or generated, agrees with it.
    df = run.read("merchants")
    bad = [
        (c, m)
        for c, m in df.select("category", "mcc").unique().iter_rows()
        if m not in CATEGORY_MCCS[c]
    ]
    assert not bad


def test_merchant_names_are_unique(run):
    df = run.read("merchants")
    assert df["name"].n_unique() == df.height


def test_scaled_flag_in_spec_controls_merchant_volume(tmp_path):
    def edit(table):
        table("merchants")["scaled"] = True

    spec = modified_spec(edit)
    run = do_run(tmp_path, as_of=date(2020, 1, 31), scale=0.1, spec=spec, stop_after="cards")
    assert run.read("merchants").height == 500  # 5000 * 0.1, instead of the unscaled 5000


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
    assert set(df["state"]) <= set(table.column("state").distribution)
    params = table.params_as(BusinessEntityParams)
    assert {n.rsplit(", ", 1)[1] for n in df["legal_name"]} <= set(params.legal_suffix_weights)
    assert (df["formed_date"] >= params.earliest_formed_date).all()


def test_entity_formed_before_first_account(run):
    first = run.read("accounts").group_by("business_entity_id").agg(pl.col("created_at").min())
    df = run.read("business_entities").join(first, left_on="id", right_on="business_entity_id")
    assert df.height == run.read("business_entities").height  # every entity has an account
    assert (df["formed_date"] < df["created_at"].dt.date()).all()


# --- accounts -----------------------------------------------------------------------------------


def test_accounts_created_with_their_entity_and_active(run):
    accounts = run.inserts("accounts")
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


def test_credit_limit_bounds(run):
    # Derived from expected spend (ADR 0006; checked against purchases in test_slice4).
    b = run.spec.platforms[PLATFORM].table("accounts").params.credit_limit
    limits = run.inserts("accounts")["credit_limit"].cast(pl.Float64)
    assert limits.min() >= b.min and limits.max() <= b.max
    assert (limits % b.round_to == 0).all()
    assert limits.n_unique() > limits.len() // 4  # derived per account, not a constant


def test_signups_grow_over_time(run):
    start, as_of = run.spec.defaults.start_date, date(2026, 11, 1)
    mid = start + (as_of - start) / 2
    created = run.inserts("accounts")["created_at"].dt.date()
    assert (created >= mid).sum() > 2 * (created < mid).sum()
    per_year = created.dt.year().value_counts().sort("created_at")
    assert per_year["count"][-2] > per_year["count"][0]  # 2025 vs 2020


def test_additional_accounts_appear_after_the_configured_delay(cache):
    spec = two_account_spec()
    run = cached_run(
        cache,
        as_of=date(2026, 11, 1),
        scale=0.02,
        spec=spec,
        name="two_accounts",
        stop_after="cards",
    )
    accounts = run.inserts("accounts").sort("created_at")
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
