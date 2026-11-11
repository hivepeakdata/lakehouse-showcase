"""Slice 6: landing corruption (ADR 0008), at scale 0.01.

End-to-end tests use the shared run (all tables to 2026-11-01) for the high-volume kinds only.
Rare kinds (`users.email` nulls at 0.1%) and each function's details are tested on large made-up
frames, which is faster and has enough rows to check a rate.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from expense_sim.config import LateArrival, NumericDistribution, load_spec
from expense_sim.corrupt import (
    Corruptor,
    apply_descriptors,
    apply_variants,
    descriptor_name,
    descriptor_rate,
    null_out,
)
from expense_sim.emit import Emitter
from expense_sim.rng import RunRng
from tests.conftest import AS_OF, PLATFORM, Run, cached_run

D = date(2024, 3, 31)  # same D as slice 5
DRIFT_DATE = date(2024, 7, 1)
META = ["_op", "_extracted_at", "_batch_id"]
DAY_RE = r"(\d{8})$"


def _spec_with(**changes):
    spec = load_spec()
    return spec.model_copy(update={"corruption": spec.corruption.model_copy(update=changes)})


def _tree(root: Path) -> dict[str, bytes]:
    return {
        str(p.relative_to(root)): p.read_bytes() for p in sorted(root.rglob("*")) if p.is_file()
    }


def _undo_rename(df: pl.DataFrame, spec) -> pl.DataFrame:
    for drift in spec.corruption.schema_drift:
        if drift.to in df.columns:
            df = df.rename({drift.to: drift.from_})
    return df


def _version_cols(spec, table: str) -> list[str]:
    t = spec.platforms[PLATFORM].table(table)
    names = {c.name for c in t.columns}
    return [t.primary_key, "_op", *(["updated_at"] if "updated_at" in names else [])]


def _day_of(df: pl.DataFrame, alias: str) -> pl.DataFrame:
    return df.with_columns(
        pl.col("_batch_id").str.extract(DAY_RE).str.to_date("%Y%m%d").alias(alias)
    )


def _read_landing(run: Run, table: str) -> pl.DataFrame:
    """Landing with each file's renamed column mapped back (files differ by column name)."""
    root = run.landing / PLATFORM / table
    frames = [
        _undo_rename(pl.read_parquet(f), run.spec) for f in sorted(root.glob("dt=*/part-*.parquet"))
    ]
    return pl.concat(frames)


def _landing(run: Run, table: str) -> pl.DataFrame:
    return _read_landing(run, table)


def _held_at_end(run: Run, table: str, as_of: date = AS_OF) -> pl.DataFrame | None:
    path = (
        run.landing.parent / "state" / PLATFORM / as_of.isoformat() / f"held_rows.{table}.parquet"
    )
    return pl.read_parquet(path) if path.exists() else None


# --- 1. truth is untouched ---------------------------------------------------------------------


def test_truth_is_byte_identical_with_corruption_on_and_off(request):
    on = cached_run(request.config.cache, as_of=D)
    off = cached_run(request.config.cache, as_of=D, spec=_spec_with(enabled=False), name="off")
    assert _tree(on.truth) == _tree(off.truth)
    assert _tree(off.landing) == _tree(off.truth)  # corruption off: landing is truth
    assert _tree(on.landing) != _tree(on.truth)


def test_snapshot_at_d_has_held_rows(request):
    """Slice 5's equivalence and chain tests start from D, so they cover held rows."""
    base = cached_run(request.config.cache, as_of=D)
    held = {
        t: f
        for t in ("transactions", "users", "cards")
        if (f := _held_at_end(base, t, D)) is not None and f.height
    }
    assert "transactions" in held
    assert (held["transactions"]["release_date"] > D).all()


# --- 2. conservation ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "table",
    ["merchants", "business_entities", "accounts", "users", "account_user_memberships", "budgets"]
    + ["cards", "transactions"],
)
def test_every_truth_version_lands_once_or_twice_or_is_held(run, table):
    keys = _version_cols(run.spec, table)
    truth = run.read(table).select(keys)
    landed = _landing(run, table).select(keys)
    held = _held_at_end(run, table)
    held = held.select(keys) if held is not None else truth.clear()

    truth_ids = truth.with_columns(pl.lit(1).alias("t"))
    assert truth_ids.select(keys).is_unique().all(), "a row version must be unique in truth"
    n_landed = landed.group_by(keys).len().rename({"len": "landed"})
    n_held = held.group_by(keys).len().rename({"len": "held"})
    both = (
        truth_ids.join(n_landed, on=keys, how="full", coalesce=True)
        .join(n_held, on=keys, how="full", coalesce=True)
        .with_columns(pl.col("t", "landed", "held").fill_null(0))
    )
    assert (both["t"] == 1).all(), "landing or held has a row version that truth doesn't"
    total = both["landed"] + both["held"]
    assert total.is_between(1, 2).all()
    # A version with nothing landed is a late row still held, and nothing else is.
    assert (both.filter(pl.col("landed") == 0)["held"] == 1).all()
    assert both.filter(pl.col("landed") == 0).height <= held.height


def test_held_rows_are_late_rows_and_cross_batch_copies(run):
    held = _held_at_end(run, "transactions")
    assert held is not None and held.height > 0
    lag = (held["release_date"] - held["event_day"]).dt.total_days()
    assert lag.is_between(1, 5).all()
    assert (held["release_date"] > AS_OF).all()
    assert held.columns[-2:] == ["event_day", "release_date"]


# --- 3. late arrivals --------------------------------------------------------------------------


def test_landing_is_1_to_5_days_after_the_event_day_never_earlier(run):
    keys = _version_cols(run.spec, "transactions")
    truth = _day_of(run.read("transactions"), "event_day").select(keys + ["event_day"])
    landed = _day_of(_landing(run, "transactions"), "arrival").select(keys + ["arrival"])
    arrivals = landed.group_by(keys).agg(
        pl.col("arrival").min().alias("first"),
        pl.col("arrival").max().alias("last"),
        pl.len().alias("landed"),
    )
    lags = truth.join(arrivals, on=keys).select(
        (pl.col("first") - pl.col("event_day")).dt.total_days().alias("lag"),
        (pl.col("last") - pl.col("event_day")).dt.total_days().alias("copy_lag"),
        "landed",
    )
    lag = lags["lag"]
    assert lag.min() == 0 and lag.max() <= 5
    late_share = (lag > 0).mean()
    assert 0.007 < late_share < 0.013  # spec: 1% (some are still held)
    assert set(lag.unique().to_list()) == {0, 1, 2, 3, 4, 5}
    # Copies obey the same window: a same-day copy lands with its row (lag 0), a cross-batch
    # copy 1-5 days after it (the original is never late, so its own lag is 0).
    copies = lags.filter(pl.col("landed") == 2)
    assert (copies["lag"] == 0).all()
    assert set(copies["copy_lag"].unique().to_list()) == {0, 1, 2, 3, 4, 5}
    # Landing's own batch id and extract time are the arrival day's.
    batch = _day_of(_landing(run, "transactions"), "arrival")
    extract_lag = (batch["_extracted_at"].dt.date() - batch["arrival"]).dt.total_days()
    assert (extract_lag == 1).all()


def test_duplicate_rate(run):
    keys = _version_cols(run.spec, "transactions")
    n = _landing(run, "transactions").group_by(keys).len()
    twice = (n["len"] >= 2).sum() / n.height
    assert 0.0015 < twice < 0.0025  # spec: 0.2% of rows get a copy (a few are still held)


def test_null_injection_on_transactions_merchant_id(run):
    share = _landing(run, "transactions")["merchant_id"].is_null().mean()
    assert 0.002 < share < 0.004
    assert run.read("transactions")["merchant_id"].null_count() == 0


def test_descriptor_rate_follows_event_day_and_format_after_drift(run):
    keys = _version_cols(run.spec, "transactions")
    truth = _day_of(run.read("transactions"), "event_day").select(
        keys + ["event_day", pl.col("merchant_name").alias("clean")]
    )
    landed = _landing(run, "transactions").group_by(keys).agg(pl.col("merchant_name").first())
    df = truth.join(landed, on=keys)
    before = df.filter(pl.col("event_day") < DRIFT_DATE)
    after = df.filter(pl.col("event_day") >= DRIFT_DATE)
    # Names already upper-case without punctuation can come through unchanged, hence the bands.
    assert 0.15 < (before["clean"] != before["merchant_name"]).mean() < 0.35
    assert (after["clean"] != after["merchant_name"]).mean() > 0.8
    names = after["merchant_name"].drop_nulls()
    assert (names == names.str.to_uppercase()).all()
    assert names.str.len_chars().max() <= 22


# --- 5. drift ----------------------------------------------------------------------------------


def test_transactions_landing_column_name_switches_by_partition_day(run):
    seen = {"merchant_name": 0, "merchant_descriptor": 0}
    for f in (run.landing / PLATFORM / "transactions").glob("dt=*/part-*.parquet"):
        day = date.fromisoformat(f.parent.name[3:])
        cols = pl.read_parquet_schema(f)
        new = day >= DRIFT_DATE
        assert ("merchant_descriptor" in cols) == new, f
        assert ("merchant_name" in cols) == (not new), f
        seen["merchant_descriptor" if new else "merchant_name"] += 1
    assert all(seen.values())
    for f in (run.truth / PLATFORM / "transactions").glob("dt=*/part-*.parquet"):
        assert "merchant_name" in pl.read_parquet_schema(f)
    assert "merchant_descriptor" not in run.read("transactions").columns


def test_late_june_row_landing_in_july_carries_the_new_name_and_old_rate():
    spec = _spec_with(
        late_arrival=LateArrival(
            rate=1.0, delay_days=NumericDistribution(type="uniform", min=1, max=1)
        ),
        duplicate_row_rate=0.0,
    )
    held: dict[str, pl.DataFrame] = {}
    c = Corruptor(spec, RunRng(5))
    june, july = date(2024, 6, 30), date(2024, 7, 1)
    df = _txn_frame(200)
    first = c.landing_batch("transactions", june, df, held)
    assert first.height == 0 and held["transactions"].height == 200
    before = held["transactions"]
    landed = c.landing_batch("transactions", july, df.clear(), held)  # empty day still lands
    assert "merchant_descriptor" in landed.columns and "merchant_name" not in landed.columns
    assert held["transactions"].height == 0
    # Released rows are exactly what was held (event-day damage, none added on arrival).
    assert landed.rename({"merchant_descriptor": "merchant_name"}).equals(before.select(df.columns))
    assert (before["event_day"] == june).all()
    # 30%-era rate: far from every row is damaged
    changed = (landed["merchant_descriptor"] != df["merchant_name"]).mean()
    assert 0.1 < changed < 0.5


def _txn_frame(n: int) -> pl.DataFrame:
    spec = load_spec()
    table = spec.platforms[PLATFORM].table("transactions")
    from expense_sim.emit import table_schema

    schema = table_schema(table)
    rng = np.random.default_rng(0)
    names = np.array(["Blue Bottle Coffee", "uber", "Smith & Sons, Inc.", "AWS", "x" * 60])
    data = {
        c: pl.Series(c, [None] * n, dtype=t)
        for c, t in schema.items()
        if c not in ("id", "merchant_name")
    }
    data["id"] = pl.Series("id", [f"id-{i}" for i in range(n)])
    data["merchant_name"] = pl.Series("merchant_name", names[rng.integers(0, 5, n)])
    return pl.DataFrame(data).select(list(schema)).with_columns(_op=pl.lit("insert"))


def test_emit_with_an_empty_batch_still_lands_released_rows(tmp_path):
    late_all = LateArrival(rate=1.0, delay_days=NumericDistribution(type="uniform", min=1, max=1))
    spec = _spec_with(late_arrival=late_all, duplicate_row_rate=0.0)
    held: dict[str, pl.DataFrame] = {}
    em = Emitter(spec, PLATFORM, tmp_path / "landing", tmp_path / "truth", RunRng(1), held)
    df = _txn_frame(30)
    d1, d2 = date(2024, 2, 1), date(2024, 2, 2)
    assert em.emit("transactions", d1, df) == 30
    assert em.emit("transactions", d2, df.clear()) == 0  # truth rows, not landing rows
    landing = tmp_path / "landing" / PLATFORM / "transactions"
    truth = tmp_path / "truth" / PLATFORM / "transactions"
    assert not (landing / "dt=2024-02-01").exists() and (truth / "dt=2024-02-01").exists()
    assert not (truth / "dt=2024-02-02").exists()
    got = pl.read_parquet(landing / "dt=2024-02-02")
    assert got.height == 30
    assert (got["_batch_id"] == f"{PLATFORM}-transactions-20240202").all()
    assert em.files_written == {"transactions": 1}


def test_released_rows_come_first_ordered_by_event_day():
    spec = _spec_with(
        late_arrival=None,
        duplicate_row_rate=0.0,
        null_injection=[],
        whitespace_and_case_noise=[],
        descriptor_noise=[],
    )
    c = Corruptor(spec, RunRng(2))
    feb1, feb2, feb3 = date(2024, 2, 1), date(2024, 2, 2), date(2024, 2, 3)
    df = _txn_frame(10)
    rows = df.with_columns(release_date=pl.lit(feb3))
    # Queued out of order: the Feb 2 rows first, then the Feb 1 rows, plus a row not due yet.
    queue = pl.concat(
        [
            rows.with_columns(event_day=pl.lit(feb2), id=pl.lit("b-") + pl.col("id")),
            rows.with_columns(event_day=pl.lit(feb1), id=pl.lit("a-") + pl.col("id")),
            rows.head(1).with_columns(
                event_day=pl.lit(feb2), release_date=pl.lit(date(2024, 2, 4)), id=pl.lit("later")
            ),
        ]
    ).select([*df.columns, "event_day", "release_date"])
    held = {"transactions": queue}
    today = df.head(2).with_columns(id=pl.lit("today") + pl.col("id"))
    out = c.landing_batch("transactions", feb3, today, held)
    ids = out["id"].to_list()
    assert out.height == 22
    assert [i[:1] for i in ids[:20]] == ["a"] * 10 + ["b"] * 10  # released, by event day
    assert ids[20:] == today["id"].to_list()  # then today's rows
    assert held["transactions"]["id"].to_list() == ["later"]


# --- 4/6. unit tests on large made-up frames ----------------------------------------------------


def test_null_out_rate_and_dtype():
    n = 200_000
    df = pl.DataFrame({"email": [f"u{i}@x.com" for i in range(n)]})
    hit = np.random.default_rng(1).random(n) < 0.001
    out = null_out(df, "email", hit)
    assert out["email"].dtype == pl.String
    assert out["email"].is_null().sum() == hit.sum()
    assert 100 < hit.sum() < 300


def test_whitespace_and_case_variants_each_appear_and_double_space_falls_back():
    variants = ["upper", "lower", "leading_space", "trailing_space", "double_space"]
    n = 50_000
    rng = np.random.default_rng(2)
    df = pl.DataFrame({"name": ["Blue Bottle", "Mono"] * (n // 2)})
    out = apply_variants(df, "name", np.ones(n, bool), rng.random(n), variants)["name"]
    shares = {
        "upper": (out == out.str.to_uppercase()) & (out.str.strip_chars() == out),
        "leading": out.str.starts_with(" "),
        "trailing": out.str.ends_with(" "),
        "double": out.str.contains("  "),
    }
    for kind, mask in shares.items():
        assert mask.sum() > 0, kind
    assert out.str.contains("Blue  Bottle", literal=True).sum() > 0
    mono = out.filter(df["name"] == "Mono")
    assert not mono.str.contains("  ").any()  # no space to double: trailing_space instead
    assert (out.str.strip_chars().str.to_lowercase() == df["name"].str.to_lowercase()).all() or (
        out.str.replace("  ", " ", literal=True).str.strip_chars().str.to_lowercase()
        == df["name"].str.to_lowercase()
    ).all()
    # untouched rows stay untouched
    keep = apply_variants(df, "name", np.zeros(n, bool), rng.random(n), variants)
    assert keep.equals(df)


def test_descriptor_format_shares_and_length():
    spec = load_spec()
    target = spec.corruption.descriptor_noise[0]
    n = 100_000
    rng = np.random.default_rng(3)
    base = np.array(["Blue Bottle Coffee", "Smith & Sons, Inc.", "AWS", "Z" * 60, "O'Neil's Café"])
    df = pl.DataFrame({"merchant_name": base[rng.integers(0, len(base), n)]})
    df = df.with_columns(pl.Series("id", range(n)))
    hit = rng.random(n) < 0.5
    out = apply_descriptors(
        df,
        target,
        hit,
        rng.random(n),
        rng.random(n),
        rng.integers(0, 36, size=(n, 6)),
    )
    assert out.filter(~pl.Series(hit))["merchant_name"].equals(
        df.filter(~pl.Series(hit))["merchant_name"]
    )
    got = out.filter(pl.Series(hit))["merchant_name"]
    assert got.str.len_chars().max() <= target.max_length
    assert (got == got.str.to_uppercase()).all()
    assert not got.str.replace_all(r"\*[A-Z0-9]{6}$", "").str.contains(r"[^A-Z0-9 *]").any()
    assert not got.str.contains("  ").any()  # punctuation removal leaves no double spaces
    ref = got.str.contains(r"\*[A-Z0-9]{6}$")
    assert abs(ref.mean() - target.reference_share) < 0.01
    for prefix, weight in target.prefixes.items():
        if prefix:
            assert abs(got.str.starts_with(prefix).mean() - weight) < 0.01, prefix
    # A long name is cut, never the prefix or the reference.
    z = got.filter(got.str.contains("ZZZZ"))
    assert z.len() > 0
    assert (z.str.len_chars() == target.max_length).all()  # 60 Z's always fill the budget
    bare = z.filter(z.str.starts_with("Z"))  # no prefix, so any `*` starts a reference
    assert bare.filter(bare.str.contains(r"\*")).str.contains(r"\*[A-Z0-9]{6}$").all()
    assert not got.str.contains(r"\s$").any()
    assert got.str.starts_with("SQ *").any()


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("Barnes & Noble", "BARNES NOBLE"),
        ("Smith & Sons, Inc.", "SMITH SONS INC"),
        ("O'Neil's Café", "ONEILS CAFE"),
        ("Straße", "STRASSE"),
        ("(Acme)  Co. ", "ACME CO"),
        ("7-Eleven", "7ELEVEN"),
    ],
)
def test_descriptor_name_is_ascii_with_single_spaces(name, expected):
    assert descriptor_name(name) == expected


def test_descriptor_rate_switches_at_the_date_by_event_day():
    target = load_spec().corruption.descriptor_noise[0]
    assert descriptor_rate(target, date(2024, 6, 30)) == 0.3
    assert descriptor_rate(target, DRIFT_DATE) == 1.0


def test_corruptor_rates_on_a_large_frame_and_draw_independence():
    """Nulls and late rows on 200k rows hit their spec rates, and the draws don't depend on the
    rate: every row hit at 10% is also hit at 20% (same uniform per row)."""
    n = 200_000
    df = _txn_frame(n).with_columns(pl.col("merchant_name").str.to_lowercase())
    held_a: dict[str, pl.DataFrame] = {}
    spec_a = _spec_with(
        late_arrival=LateArrival(
            rate=0.1, delay_days=NumericDistribution(type="uniform", min=1, max=5)
        ),
        duplicate_row_rate=0.0,
        descriptor_noise=[],
    )
    Corruptor(spec_a, RunRng(9)).landing_batch("transactions", D, df, held_a)
    spec_b = _spec_with(
        late_arrival=LateArrival(
            rate=0.2, delay_days=NumericDistribution(type="uniform", min=1, max=5)
        ),
        duplicate_row_rate=0.0,
        descriptor_noise=[],
    )
    held_b: dict[str, pl.DataFrame] = {}
    Corruptor(spec_b, RunRng(9)).landing_batch("transactions", D, df, held_b)
    a, b = held_a["transactions"], held_b["transactions"]
    assert abs(a.height / n - 0.1) < 0.005 and abs(b.height / n - 0.2) < 0.005
    assert set(a["id"]) <= set(b["id"])
    delays = (a["release_date"] - a["event_day"]).dt.total_days()
    counts = delays.value_counts()["count"]
    assert delays.min() == 1 and delays.max() == 5
    assert counts.min() / counts.sum() > 0.18  # equal weight, 20% each


def test_cross_batch_share_of_duplicates():
    n = 400_000
    df = _txn_frame(n)
    spec = _spec_with(
        late_arrival=LateArrival(
            rate=0.0, delay_days=NumericDistribution(type="uniform", min=1, max=5)
        ),
        duplicate_row_rate=0.05,
        duplicate_cross_batch_share=0.5,
        descriptor_noise=[],
    )
    held: dict[str, pl.DataFrame] = {}
    out = Corruptor(spec, RunRng(4)).landing_batch("transactions", D, df, held)
    copies = out.height - n
    cross = held["transactions"].height
    assert abs((copies + cross) / n - 0.05) < 0.002
    assert abs(cross / (copies + cross) - 0.5) < 0.02
    # a copy is an exact copy of the row that landed
    dup_ids = out.filter(pl.col("id").is_duplicated())
    assert dup_ids.height == 2 * copies
    assert dup_ids.unique().height == copies
    assert set(held["transactions"]["id"]) <= set(out["id"])  # cross copies of rows that landed
