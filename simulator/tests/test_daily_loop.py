"""The daily loop's contract for later slices: `advance` + `create`, `_op` tracking, saved state.

Slice 1 has no lifecycle yet, so these tests plug a fake `advance` into the real loop. They pin
the interface slice 2 builds on, so it is agreed (and tested) before the first real lifecycle.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal

import polars as pl
import pytest

from expense_sim.config import load_spec
from expense_sim.emit import conform
from expense_sim.generators import ADVANCERS, accounts
from expense_sim.rng import RunRng
from expense_sim.world import PENDING_SCHEMA, World
from tests.conftest import PLATFORM, cached_run, do_run, modified_spec
from tests.invariants import assert_primary_keys_valid, assert_update_timestamps

AS_OF = date(2021, 12, 31)
SCALE = 0.2


def _fake_advance(world, day, rng):
    """On the 15th, flip the oldest account between suspended and active at noon (draws from rng).

    Returns the columns in reverse order: the loop must put them back in spec order.
    """
    rng.random(5)
    current = world.table_frame("accounts")
    if day.day != 15 or current.is_empty():
        return current.head(0)
    noon = datetime(day.year, day.month, day.day, 12, tzinfo=UTC)
    one = current.sort("created_at").head(1)
    changed = one.with_columns(
        status=pl.when(pl.col("status") == "active")
        .then(pl.lit("suspended"))
        .otherwise(pl.lit("active")),
        status_changed_at=pl.lit(noon),
        updated_at=pl.lit(noon),
    )
    return changed.select(changed.columns[::-1])


def test_advance_emits_updates_without_changing_what_create_draws(tmp_path, cache, monkeypatch):
    baseline = cached_run(cache, as_of=AS_OF, scale=SCALE)  # before the patch below
    monkeypatch.setitem(ADVANCERS, "accounts", _fake_advance)
    run = do_run(tmp_path / "adv", as_of=AS_OF, scale=SCALE)

    raw = run.read("accounts")
    inserts = raw.filter(pl.col("_op") == "insert")
    updates = raw.filter(pl.col("_op") == "update")

    # create draws are independent of advance: the inserts are identical to the baseline run.
    assert inserts.equals(baseline.inserts("accounts"))
    # advance output is tagged as updates of existing rows, one row per changed key per batch.
    assert updates.height >= 3
    assert set(updates["id"]) <= set(inserts["id"])
    assert updates.group_by("id", "_batch_id").len()["len"].max() == 1
    # Updates are full rows, and each one was computed from the *latest* state: updated_at keeps
    # growing across batches, which only happens if world.table_frame returns the newest version.
    target = updates["id"][0]
    history = raw.filter(pl.col("id") == target).sort("_extracted_at")
    assert history["_op"].to_list()[0] == "insert"
    assert history["updated_at"].is_sorted(descending=False)
    assert history["updated_at"].n_unique() == history.height
    assert_primary_keys_valid(raw, "id")
    assert_update_timestamps(raw, "id")
    # The loop reordered the advance output to the spec's column order, same as inserts.
    expected = [c.name for c in run.spec.platforms[PLATFORM].table("accounts").columns]
    assert raw.columns[: len(expected)] == expected
    assert raw.schema["credit_limit"] == pl.Decimal(18, 2)
    # Final state reflects the updates, and key count is unaffected.
    final = run.final_state("accounts")
    assert final.height == inserts.height
    assert final.filter(pl.col("id") == target)["status"].item() == history["status"][-1]


def test_world_table_frame_keeps_latest_version_per_key():
    world = World.create(load_spec(), PLATFORM, date(2020, 1, 1), date(2020, 2, 1), 0.01, 42)
    assert world.table_frame("accounts").is_empty()
    first = accounts.create(world, date(2020, 1, 1), RunRng(1).for_key("x"))
    assert first.is_empty()  # no entities emitted yet
    row = pl.DataFrame(
        {"id": ["a1"], "business_entity_id": ["e1"], "name": ["Acme"], "status": ["active"]}
    ).with_columns(
        created_at=pl.lit(date(2020, 1, 2)).cast(pl.Datetime("us", "UTC")),
        status_changed_at=pl.lit(date(2020, 1, 2)).cast(pl.Datetime("us", "UTC")),
        closed_at=pl.lit(None, dtype=pl.Datetime("us", "UTC")),
        credit_limit=pl.lit(5000).cast(pl.Decimal(18, 2)),
        updated_at=pl.lit(date(2020, 1, 2)).cast(pl.Datetime("us", "UTC")),
    )
    world.insert("accounts", row)
    world.update("accounts", row.with_columns(status=pl.lit("closed")))
    current = world.table_frame("accounts")
    assert current.height == 1
    assert current["status"].item() == "closed"
    with pytest.raises(ValueError, match="unknown or repeated keys"):
        world.update("accounts", row.with_columns(id=pl.lit("nope")))


def test_update_timestamp_check_fails_on_broken_data(run):
    """Guard: the shared check rejects updates that are on the wrong day or go backwards."""
    raw = run.read("accounts")
    first = raw.head(1)
    late_day = first.with_columns(
        _op=pl.lit("update"),
        _extracted_at=pl.col("_extracted_at") + pl.duration(days=3),
        _batch_id=pl.lit(f"{PLATFORM}-accounts-{first['created_at'].dt.date().item():%Y%m%d}"),
    )
    wrong_day = late_day.with_columns(
        updated_at=pl.col("updated_at") + pl.duration(days=3),
        status=pl.lit("suspended"),
        status_changed_at=pl.col("status_changed_at") + pl.duration(days=3),
    )
    with pytest.raises(AssertionError, match="batch day"):
        assert_update_timestamps(pl.concat([first, wrong_day]), "id")
    backwards = late_day.with_columns(updated_at=pl.col("updated_at") - pl.duration(seconds=1))
    with pytest.raises(AssertionError):
        assert_update_timestamps(pl.concat([first, backwards]), "id")


def test_overdue_pending_accounts_are_created_on_the_next_run():
    """A skipped day must not lose queued accounts (matters for the `day` command, slice 5)."""
    world = World.create(load_spec(), PLATFORM, date(2020, 1, 1), date(2020, 3, 1), 0.01, 42)
    world.pending["accounts"] = pl.DataFrame(
        {
            "business_entity_id": ["e-overdue", "e-later"],
            "base_name": ["Acme Labs", "Beta Works"],
            "ordinal": [1, 1],
            "due_date": [date(2020, 1, 5), date(2020, 2, 1)],
        },
        schema=PENDING_SCHEMA,
    )
    day = date(2020, 1, 10)  # the 5th was skipped
    df = accounts.create(world, day, RunRng(42).for_key("accounts", day.toordinal()))
    assert df["business_entity_id"].to_list() == ["e-overdue"]
    assert world.pending["accounts"]["business_entity_id"].to_list() == ["e-later"]


def test_generator_constants_come_from_the_spec(cache):
    def edit(table):
        table("business_entities")["params"]["two_word_name_share"] = 1.0
        table("business_entities")["params"]["legal_suffix_weights"] = {"LLC": 1.0}
        table("accounts")["params"]["trade_name_shorten_rate"] = 0.0

    spec = modified_spec(edit)
    run = cached_run(cache, as_of=AS_OF, scale=SCALE, spec=spec, name="spec_constants")
    entities = run.read("business_entities")
    assert entities.height > 20
    assert not entities["legal_name"].str.contains(" & ").any()
    assert entities["legal_name"].str.ends_with(", LLC").all()
    # No shortening: every first account's name is its entity's legal name minus the suffix.
    joined = run.read("accounts").join(entities, left_on="business_entity_id", right_on="id")
    assert (joined["name"] + ", LLC" == joined["legal_name"]).all()


def test_conform_reorders_but_never_casts(run):
    """Floats must not become money, and type drift must fail loudly, not be coerced."""
    table = run.spec.platforms[PLATFORM].table("accounts")
    names = [c.name for c in table.columns]
    good = run.read("accounts").head(3).select(names[::-1])
    assert conform(good, table).columns == [c.name for c in table.columns]

    float_money = good.with_columns(credit_limit=pl.col("credit_limit").cast(pl.Float64))
    with pytest.raises(TypeError, match="credit_limit"):
        conform(float_money, table)
    with pytest.raises(ValueError, match="missing columns"):
        conform(good.drop("name"), table)
    with pytest.raises(ValueError, match="unexpected columns"):
        conform(good.with_columns(extra=pl.lit(1)), table)
    # A float 2.675 would round to 2.68 in polars (2.675 is stored as 2.67499...): the reason
    # money is built from integer cents and conform refuses the cast.
    assert pl.Series([2.675]).cast(pl.Decimal(18, 2)).item() != Decimal("2.67")


def test_loop_fails_when_advance_returns_float_money(tmp_path, monkeypatch):
    def float_advance(world, day, rng):
        frame = _fake_advance(world, day, rng)
        return frame.with_columns(credit_limit=pl.col("credit_limit").cast(pl.Float64))

    monkeypatch.setitem(ADVANCERS, "accounts", float_advance)
    with pytest.raises(TypeError, match="credit_limit"):
        do_run(tmp_path, as_of=AS_OF, scale=SCALE)


def test_params_from_yaml_arrive_typed_even_when_written_differently(cache):
    """An unquoted YAML date parses to a `date`, not a str; generators must not care."""

    def edit(table):
        table("business_entities")["params"]["earliest_formed_date"] = date(1995, 6, 1)

    spec = modified_spec(edit)
    assert spec.platforms[PLATFORM].table("business_entities").params.earliest_formed_date == date(
        1995, 6, 1
    )
    run = cached_run(cache, as_of=date(2020, 12, 31), scale=SCALE, spec=spec, name="yaml_date")
    assert (run.read("business_entities")["formed_date"] >= date(1995, 6, 1)).all()
