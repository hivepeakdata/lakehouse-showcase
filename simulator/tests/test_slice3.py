"""Slice 3 tests: budgets, cards and the cascade of ADR 0004.

Invariants covered (docs/simulator-design.md): 1 and 2 for the new tables, 7, 8 (budget part), 11
and 12 (cards and budgets), 13. The cascade deriver has a direct recompute-and-compare test (ADR
0003, rule 5). Rate and calibration checks use a larger run (scale 0.2).
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal

import numpy as np
import polars as pl
import pytest

from expense_sim.config import load_spec
from expense_sim.emit import conform, table_schema
from expense_sim.generators import ADVANCERS, CREATORS, DERIVERS, budgets, children
from expense_sim.pools import BUDGET_NAMES
from expense_sim.world import CHILD_PENDING_SCHEMA, TableChanges, World
from tests.conftest import PLATFORM, cached_run
from tests.invariants import BATCH_DAY, assert_primary_keys_valid, assert_update_timestamps

MEMBERSHIPS = "account_user_memberships"
AS_OF = date(2026, 11, 1)
UPDATES_ONLY = pl.col("_op") == "update"


@pytest.fixture(scope="module")
def big(request):
    return cached_run(request.config.cache, scale=0.2, stop_after="cards")


def _at(frame: pl.DataFrame, key: str, versions: pl.DataFrame, **cols: str) -> pl.DataFrame:
    """Attach, to each row of `frame` (by its `created_at`), the columns of the latest version of
    `versions` (a table's raw rows, keyed by `id`) that existed then.

    `cols` maps new column name -> column of `versions`."""
    right = versions.sort("updated_at").select(
        pl.col("id").alias(key),
        pl.col("updated_at").alias("_v_at"),
        **{n: pl.col(c) for n, c in cols.items()},
    )
    return frame.sort("created_at").join_asof(
        right, left_on="created_at", right_on="_v_at", by=key, check_sortedness=False
    )


# --- registration and spec ---------------------------------------------------------------------


def test_slice3_tables_are_registered():
    assert {"budgets", "cards"} <= set(CREATORS)
    assert {"budgets", "cards"} <= set(ADVANCERS)
    assert "cards" in DERIVERS and "budgets" not in DERIVERS  # only the cards have a cascade


# --- invariants 1, 2 ----------------------------------------------------------------------------


@pytest.mark.parametrize("table", ["budgets", "cards"])
def test_inv1_primary_keys_unique_per_batch(run, table):
    assert_primary_keys_valid(run.read(table), "id")


def test_inv2_foreign_keys_resolve_and_parents_arrive_first(run):
    refs = {
        "budgets": [("account_id", "accounts"), ("owner_user_id", "users")],
        "cards": [
            ("account_id", "accounts"),
            ("budget_id", "budgets"),
            ("cardholder_user_id", "users"),
        ],
    }
    for child, columns in refs.items():
        rows = run.inserts(child).with_columns(day=BATCH_DAY)
        for col, parent in columns:
            first_seen = run.inserts(parent).select(
                pl.col("id").alias(col), BATCH_DAY.alias("parent_day")
            )
            joined = rows.join(first_seen, on=col, how="left")
            assert joined["parent_day"].null_count() == 0, f"{child}.{col} dangling"
            assert (joined["parent_day"] <= joined["day"]).all(), f"{child}.{col} early"


# --- invariant 11 -------------------------------------------------------------------------------


def test_inv11_budget_updates_are_on_their_batch_day_and_move_forward(run):
    raw = run.read("budgets")
    assert_update_timestamps(raw, "id", status_col=None)
    updates = raw.filter(UPDATES_ONLY)
    assert updates["is_archived"].all()  # archiving is the only update a budget gets


def test_inv11_card_updates_and_canceling_updates(big):
    raw = big.read("cards")
    assert_update_timestamps(raw, "id", status_col=None)
    canceling = raw.filter(UPDATES_ONLY & (pl.col("status") == "canceled"))
    assert canceling.height > 50
    assert (canceling["canceled_at"] == canceling["updated_at"]).all()


# --- invariants 7, 8 and 13: budgets ------------------------------------------------------------


def test_budget_owner_and_account_state_when_created(run):
    b = run.inserts("budgets")
    assert b.height > 100
    # The owner has an active membership in the account at created_at (inv 13).
    m = run.final_state(MEMBERSHIPS).select(
        "account_id", owner_user_id="user_id", m_created="created_at", removed_at="removed_at"
    )
    joined = b.join(m, on=["account_id", "owner_user_id"], how="left")
    assert joined["m_created"].null_count() == 0, "owner is not a member of the account"
    assert (joined["m_created"] <= joined["created_at"]).all()
    assert (joined["removed_at"].is_null() | (joined["removed_at"] > joined["created_at"])).all()
    # The account is active at created_at and older (inv 7, 13).
    at = _at(b, "account_id", run.read("accounts"), a_status="status", credit_limit="credit_limit")
    assert (at["a_status"] == "active").all(), "budget created in a non-active account"
    created = run.inserts("accounts").select(account_id="id", a_created="created_at")
    joined = b.join(created, on="account_id")
    assert (joined["created_at"] >= joined["a_created"]).all()


def test_budget_fields_follow_the_spec(run):
    b = run.final_state("budgets")
    assert b.select(pl.struct("account_id", "name").n_unique()).item() == b.height  # inv 13
    one_time = b["period"] == "one_time"
    assert one_time.sum() > 5
    assert b.filter(one_time)["end_date"].is_not_null().all()
    assert b.filter(~one_time)["end_date"].is_null().all()
    assert (b.filter(one_time)["end_date"] > b.filter(one_time)["start_date"]).all()
    days = (b.filter(one_time)["end_date"] - b.filter(one_time)["start_date"]).dt.total_days()
    assert days.min() >= 7 and days.max() <= 90
    assert (b["start_date"] == b["created_at"].dt.date()).all()
    assert (b["amount"].cast(pl.Int64) % 50 == 0).all()
    # A monthly amount of whole steps, times the period's factor (ADR 0006).
    step = run.spec.platforms[PLATFORM].table("budgets").params.amount_round_to
    b2 = b.with_columns(f=_period_factor(run))
    cents = (b2["amount"] * 100).cast(pl.Int64)
    assert (cents % (b2["f"] * int(step * 100)) == 0).all()
    assert (b2["amount"] >= step * b2["f"]).all()
    assert set(b["name"].str.replace(r" \d+$", "")) <= set(BUDGET_NAMES)


def _period_factor(run) -> pl.Expr:
    factors = run.spec.platforms[PLATFORM].table("budgets").params.period_amount_factor
    return pl.col("period").replace_strict(factors, return_dtype=pl.Int64)


def test_inv8_budget_amount_never_exceeds_the_credit_limit(run):
    # The cap is per period: credit_limit is monthly (revolving), so it scales with the period.
    b = run.inserts("budgets").with_columns(f=_period_factor(run))
    at = _at(b, "account_id", run.read("accounts"), credit="credit_limit")
    assert (at["amount"] <= at["credit"] * at["f"]).all()
    # Limits only go up and amounts never change, so the final limit holds too.
    final = run.final_state("accounts").select(account_id="id", credit="credit_limit")
    j = b.join(final, on="account_id")
    assert (j["amount"] <= j["credit"] * j["f"]).all()


def test_budget_amount_is_capped_at_the_credit_limit(cache):
    """Guard for the cap: with tiny credit limits, amounts must be clipped, not drawn freely."""
    from tests.conftest import modified_spec

    def edit(table):
        table("accounts")["params"]["credit_limit"] = {"min": 1000, "max": 1000, "round_to": 1000}
        table("budgets")["params"]["spend_headroom"].update({"median": 5.0, "min": 3.0})

    spec = modified_spec(edit)
    run = cached_run(
        cache,
        as_of=date(2021, 3, 31),
        scale=0.05,
        spec=spec,
        name="tiny_credit",
        stop_after="cards",
    )
    b = run.inserts("budgets").with_columns(f=_period_factor(run))
    assert b.height > 20
    assert (b["period"] != "monthly").any()  # the factor is exercised, not only monthly budgets
    at = _at(b, "account_id", run.read("accounts"), credit="credit_limit")
    cap = at["credit"] * at["f"]
    assert (at["amount"] <= cap).all()
    assert (at["amount"] == cap).mean() > 0.9  # sized far above the limit: clipped to it


def test_budget_lifecycle(big):
    raw = big.read("budgets")
    final = big.final_state("budgets")
    accounts = big.final_state("accounts").select(account_id="id", closed_at="closed_at")
    archived = final.filter(pl.col("is_archived")).join(accounts, on="account_id")
    assert archived.height > 50
    # One-time budgets archive the day after end_date, recurring ones whenever.
    one_time = archived.filter(pl.col("period") == "one_time")
    assert one_time.height > 10
    assert (one_time["updated_at"].dt.date() == one_time["end_date"].dt.offset_by("1d")).all()
    assert archived.filter(pl.col("period") != "one_time").height > 10
    # Archiving is terminal: the archived version is the last one, and it is the only update.
    assert raw.filter(pl.col("is_archived")).group_by("id").len()["len"].max() == 1
    # Closing does not archive (ADR 0004): no budget of a closed account changes after closure.
    assert (
        archived["closed_at"].is_null() | (archived["updated_at"] <= archived["closed_at"])
    ).all()
    # An unarchived one-time budget past its end is only ever in a closed account.
    stale = final.filter(
        (pl.col("period") == "one_time") & ~pl.col("is_archived") & (pl.col("end_date") < AS_OF)
    ).join(accounts, on="account_id")
    assert stale["closed_at"].is_not_null().all()


def test_budgets_of_closed_accounts_stay_unarchived(big):
    closed = big.final_state("accounts").filter(pl.col("status") == "closed")
    b = big.final_state("budgets").join(
        closed.select(account_id="id", closed_at="closed_at"), on="account_id"
    )
    assert b.height > 20
    assert (b["created_at"] <= b["closed_at"]).all()  # no child activity after closure
    assert (~b["is_archived"] | (b["updated_at"] <= b["closed_at"])).any()  # some archived before


# --- invariants 7, 8, 12 and 13: cards ----------------------------------------------------------


def test_card_references_and_state_when_issued(run):
    c = run.inserts("cards")
    assert c.height > 200
    b = run.final_state("budgets").select(
        budget_id="id", b_account="account_id", b_created="created_at", b_amount="amount",
        archived_at=pl.when(pl.col("is_archived")).then(pl.col("updated_at")),
    )  # fmt: skip
    j = c.join(b, on="budget_id")
    assert (j["account_id"] == j["b_account"]).all(), "card and budget belong to different accounts"
    assert (j["created_at"] >= j["b_created"]).all()
    assert (j["archived_at"].is_null() | (j["archived_at"] > j["created_at"])).all(), (
        "card issued against an archived budget"
    )
    m = run.final_state(MEMBERSHIPS).select(
        "account_id", cardholder_user_id="user_id", m_created="created_at", removed_at="removed_at"
    )
    j = c.join(m, on=["account_id", "cardholder_user_id"], how="left")
    assert j["m_created"].null_count() == 0, "cardholder is not a member of the account"
    assert (j["created_at"] >= j["m_created"]).all()
    assert (j["removed_at"].is_null() | (j["removed_at"] > j["created_at"])).all()
    at = _at(c, "account_id", run.read("accounts"), a_status="status")
    assert (at["a_status"] == "active").all(), "card issued in a non-active account"


def test_card_fields_follow_the_spec(big):
    c = big.final_state("cards")
    assert c["last_four"].str.contains(r"^[0-9]{4}$").all()
    assert (c["expiration_date"] == c["expiration_date"].dt.month_end()).all()
    years = (c["expiration_date"].dt.year() - c["created_at"].dt.year()).unique()
    assert set(years) <= {3}  # month_end of the same month, three years on
    assert (c["expiration_date"] > c["created_at"].dt.date()).all()
    share_virtual = (c["type"] == "virtual").mean()
    assert abs(share_virtual - 0.90) < 0.03
    null_share = c["spend_limit"].is_null().mean()
    assert abs(null_share - 0.40) < 0.04
    limited = c.filter(pl.col("spend_limit").is_not_null())
    assert (limited["spend_limit"].cast(pl.Int64) % 50 == 0).all()
    step = big.spec.platforms[PLATFORM].table("cards").params.spend_limit_round_to
    assert limited["spend_limit"].min() >= step  # multiples of the step: inv 8 test


def test_inv8_spend_limit_is_within_the_budget_amount(big):
    c = big.final_state("cards").filter(pl.col("spend_limit").is_not_null())
    b = big.final_state("budgets").select(
        budget_id="id", amount="amount", f=_period_factor(big), period="period"
    )
    j = c.join(b, on="budget_id")
    assert j.height > 1000
    assert (j["spend_limit"] <= j["amount"]).all()
    # spend_limit is per budget period: a monthly-sized amount times the period's factor.
    cents = (j["spend_limit"] * 100).cast(pl.Int64)
    assert (cents % (j["f"] * 5000) == 0).all()
    assert (j["period"] == "annual").any()
    annual = j.filter(pl.col("period") == "annual")["spend_limit"].median()
    monthly = j.filter(pl.col("period") == "monthly")["spend_limit"].median()
    assert annual > 4 * monthly


def test_inv12_canceled_at_iff_canceled_and_canceled_is_terminal(big):
    raw = big.read("cards").sort("id", "_extracted_at")
    assert ((raw["status"] == "canceled") == raw["canceled_at"].is_not_null()).all()
    last = raw.group_by("id", maintain_order=True).agg(
        n=pl.len(), n_canceled=(pl.col("status") == "canceled").sum()
    )
    assert (last["n_canceled"] <= 1).all(), "a canceled card changed again"
    canceled = raw.filter(pl.col("status") == "canceled")
    assert (canceled["canceled_at"] == canceled["updated_at"]).all()
    assert (canceled["canceled_at"] > canceled["created_at"]).all()


def _trigger_times(run) -> pl.DataFrame:
    """For each card (final state), the time its account closed, its cardholder's membership was
    removed or its budget was archived (the earliest), from stored columns only."""
    cards = run.final_state("cards")
    closed = run.final_state("accounts").select(account_id="id", closed_at="closed_at")
    removed = run.final_state(MEMBERSHIPS).select(
        "account_id", cardholder_user_id="user_id", removed_at="removed_at"
    )
    archived = run.final_state("budgets").select(
        budget_id="id", archived_at=pl.when(pl.col("is_archived")).then(pl.col("updated_at"))
    )
    return (
        cards.join(closed, on="account_id")
        .join(removed, on=["account_id", "cardholder_user_id"])
        .join(archived, on="budget_id")
        .with_columns(trigger=pl.min_horizontal("closed_at", "removed_at", "archived_at"))
    )


def _assert_cascade_holds(versions: pl.DataFrame, cards: pl.DataFrame) -> None:
    """ADR 0004's invariant: no card version is active or frozen at or after its trigger, the
    final state is canceled, and a cancellation is never later than the trigger."""
    t = cards.select("id", "trigger", "status", "canceled_at").filter(
        pl.col("trigger").is_not_null()
    )
    live_after = versions.join(t.select("id", "trigger"), on="id").filter(
        (pl.col("status") != "canceled") & (pl.col("updated_at") >= pl.col("trigger"))
    )
    assert live_after.height == 0, "a card was active or frozen after its trigger"
    assert (t["status"] == "canceled").all(), "a triggered card is not canceled"
    assert (t["canceled_at"] <= t["trigger"]).all(), "canceled after its trigger"


def test_inv12_no_card_is_live_after_its_trigger(big):
    cards = _trigger_times(big)
    triggered = cards.filter(pl.col("trigger").is_not_null())
    assert triggered.height > 300
    _assert_cascade_holds(big.read("cards"), cards)
    # Each cause was exercised, and a cascaded cancellation is exactly the event's time.
    for cause in ("closed_at", "removed_at", "archived_at"):
        assert (triggered["canceled_at"] == triggered[cause]).sum() > 10, cause
    cascaded = triggered.filter(pl.col("canceled_at") == pl.col("trigger"))
    assert cascaded.height > 0.5 * triggered.height  # most triggered cards are canceled by it


def test_cascade_check_fails_on_broken_data(big):
    cards = _trigger_times(big)
    victim = cards.filter(pl.col("trigger").is_not_null()).head(1)
    versions = big.read("cards")
    # Late: the cancellation is after the trigger (advance won the race).
    late = cards.with_columns(
        canceled_at=pl.when(pl.col("id") == victim["id"].item())
        .then(pl.col("trigger") + pl.duration(hours=1))
        .otherwise(pl.col("canceled_at"))
    )
    with pytest.raises(AssertionError, match="after its trigger"):
        _assert_cascade_holds(versions, late)
    # Never canceled.
    live = cards.with_columns(
        status=pl.when(pl.col("id") == victim["id"].item())
        .then(pl.lit("active"))
        .otherwise(pl.col("status"))
    )
    with pytest.raises(AssertionError, match="not canceled"):
        _assert_cascade_holds(versions, live)
    # An update after the trigger that leaves the card live.
    row = versions.filter(pl.col("id") == victim["id"].item()).sort("_extracted_at").head(1)
    after = row.with_columns(
        _op=pl.lit("update"),
        status=pl.lit("frozen"),
        updated_at=victim["trigger"].item() + pl.duration(minutes=5),
    )
    with pytest.raises(AssertionError, match="active or frozen after"):
        _assert_cascade_holds(pl.concat([versions, after]), cards)


# --- the cascade deriver, recomputed (ADR 0003 rule 5) ------------------------------------------

_DEFAULTS = {
    "accounts": dict(
        business_entity_id="e", name="n", status="active", credit_limit=Decimal("5000.00")
    ),
    "budgets": dict(
        owner_user_id="u", name="b", period="monthly", amount=Decimal("500.00"), is_archived=False
    ),
    "cards": dict(
        type="virtual", status="active", spend_limit=None, last_four="1234", canceled_at=None
    ),
}


def _t(day: int, hour: int) -> datetime:
    return datetime(2020, 2, day, hour, tzinfo=UTC)


def _rows(world: World, table: str, rows: list[dict]) -> pl.DataFrame:
    spec_table = world.platform.table(table)
    schema = table_schema(spec_table)
    base = {
        "created_at": _t(1, 0),
        "updated_at": _t(1, 0),
        "status_changed_at": _t(1, 0),
        "closed_at": None,
        "removed_at": None,
        "start_date": date(2020, 2, 1),
        "end_date": None,
        "expiration_date": date(2023, 2, 28),
        **_DEFAULTS.get(table, {}),
    }
    filled = [{c: {**base, **r}.get(c) for c in schema} for r in rows]
    return conform(pl.DataFrame(filled, schema=schema), spec_table)


def test_cascade_deriver_recomputes_from_stored_columns():
    world = World.create(load_spec(), PLATFORM, date(2020, 1, 1), date(2020, 3, 1), 0.01, 42)
    today = date(2020, 2, 10)
    # a1 closes today at 09:00; a3 closed on an earlier day; a2 stays open.
    accounts = _rows(world, "accounts", [
        {"id": "a1", "status": "closed", "closed_at": _t(10, 9), "updated_at": _t(10, 9)},
        {"id": "a2"},
        {"id": "a3", "status": "closed", "closed_at": _t(5, 9), "updated_at": _t(5, 9)},
    ])  # fmt: skip
    budgets = _rows(world, "budgets", [
        {"id": "b1", "account_id": "a1", "is_archived": True, "updated_at": _t(10, 7)},
        {"id": "b2", "account_id": "a2", "is_archived": True, "updated_at": _t(10, 8)},
        {"id": "b3", "account_id": "a2"},
        {"id": "b4", "account_id": "a1"},
        {"id": "b5", "account_id": "a3"},
    ])  # fmt: skip
    members = _rows(world, MEMBERSHIPS, [
        {"id": "m1", "account_id": "a2", "user_id": "u1", "role": "cardholder",
         "removed_at": _t(10, 10), "updated_at": _t(10, 10)},
        {"id": "m2", "account_id": "a2", "user_id": "u2", "role": "cardholder"},
    ])  # fmt: skip
    cards = _rows(world, "cards", [
        {"id": "c-account", "account_id": "a1", "budget_id": "b4", "cardholder_user_id": "u9"},
        {"id": "c-member", "account_id": "a2", "budget_id": "b3", "cardholder_user_id": "u1"},
        {"id": "c-budget", "account_id": "a2", "budget_id": "b2", "cardholder_user_id": "u2"},
        {"id": "c-both", "account_id": "a1", "budget_id": "b1", "cardholder_user_id": "u9",
         "status": "frozen"},
        {"id": "c-fine", "account_id": "a2", "budget_id": "b3", "cardholder_user_id": "u2"},
        {"id": "c-done", "account_id": "a1", "budget_id": "b4", "cardholder_user_id": "u9",
         "status": "canceled", "canceled_at": _t(3, 3), "updated_at": _t(3, 3)},
        {"id": "c-earlier", "account_id": "a3", "budget_id": "b5", "cardholder_user_id": "u9",
         "status": "canceled", "canceled_at": _t(5, 9), "updated_at": _t(5, 9)},
    ])  # fmt: skip
    for name, frame in (
        ("accounts", accounts),
        ("budgets", budgets),
        (MEMBERSHIPS, members),
        ("cards", cards),
    ):
        world.insert(name, frame)
    changes = {
        "accounts": TableChanges(accounts.head(0), accounts.filter(pl.col("id") == "a1")),
        "budgets": TableChanges(budgets.head(0), budgets.filter(pl.col("id").is_in(["b1", "b2"]))),
        MEMBERSHIPS: TableChanges(members.head(0), members.filter(pl.col("id") == "m1")),
    }

    derived = conform(DERIVERS["cards"](world, today, changes), world.platform.table("cards"))
    expected = {  # earliest trigger wins when several happened today
        "c-account": _t(10, 9),
        "c-member": _t(10, 10),
        "c-budget": _t(10, 8),
        "c-both": _t(10, 7),
    }
    assert derived["id"].to_list() == sorted(expected)
    for row in derived.iter_rows(named=True):
        assert row["status"] == "canceled"
        assert row["canceled_at"] == row["updated_at"] == expected[row["id"]]
    # Rule 7 and terminal cancellation: once applied, the same day's changes derive nothing.
    world.update("cards", derived)
    assert DERIVERS["cards"](world, today, changes).height == 0
    assert world.table_frame("cards").filter(pl.col("id") == "c-fine")["status"].item() == "active"


# --- queues of delayed children -----------------------------------------------------------------


def test_children_wait_while_suspended_and_are_dropped_when_closed():
    world = World.create(load_spec(), PLATFORM, date(2020, 1, 1), date(2020, 3, 1), 0.01, 42)
    world.insert("accounts", _rows(world, "accounts", [
        {"id": "open"}, {"id": "paused", "status": "suspended"}, {"id": "gone", "status": "closed"},
    ]))  # fmt: skip
    world.pending["budgets"] = pl.DataFrame(
        {
            "account_id": ["open", "paused", "gone", "open"],
            "due_date": [date(2020, 2, 5), date(2020, 2, 10), date(2020, 2, 10), date(2020, 3, 1)],
        },
        schema=CHILD_PENDING_SCHEMA,
    )
    ready = children.take_ready(world, "budgets", date(2020, 2, 10))  # the 5th was skipped
    assert ready["account_id"].to_list() == ["open"]
    left = world.pending["budgets"].sort("due_date")
    assert left["account_id"].to_list() == ["paused", "open"]  # closed dropped, paused waits


def test_budget_names_are_unique_within_an_account_even_past_the_pool():
    rng = np.random.default_rng(1)
    n = 3 * len(BUDGET_NAMES)
    names = budgets._unique_names(rng, np.array(["a"] * n), pl.Series([], dtype=pl.String))
    assert len(set(names)) == n
    taken = pl.Series(["a|Travel", "a|Software"])
    more = budgets._unique_names(rng, np.array(["a", "a", "b"] * 5), taken)
    keys = [f"{a}|{x}" for a, x in zip(["a", "a", "b"] * 5, more, strict=True)]
    assert len(set(keys)) == 15 and not set(keys) & set(taken)


def test_pick_one_follows_weights_and_handles_accounts_without_candidates():
    cands = pl.DataFrame(
        {"account_id": ["a", "a", "b"], "w": [0.75, 0.25, 1.0], "who": ["x", "y", "z"]}
    )
    rng = np.random.default_rng(3)
    n = 20_000
    picked = children.pick_one(np.array(["a"] * n), rng.random(n), cands)
    assert picked.height == n
    assert abs((picked["who"] == "x").mean() - 0.75) < 0.02
    assert children.pick_one(np.array(["b", "c"]), np.array([0.99, 0.5]), cands)[
        "who"
    ].to_list() == [
        "z",
        None,
    ]


# --- lifecycle ----------------------------------------------------------------------------------


def test_card_transitions_follow_the_spec(big):
    versions = (
        big.read("cards")
        .sort("id", "_extracted_at")
        .with_columns(day=BATCH_DAY, prev=pl.col("status").shift(1).over("id"))
        .filter(UPDATES_ONLY)
    )
    seen = set(versions.select("prev", "status").unique().iter_rows())
    assert seen == {
        ("active", "frozen"),
        ("frozen", "active"),
        ("active", "canceled"),
        ("frozen", "canceled"),
    }
    # A freeze that ends by itself does so within 1-14 days.
    freezes = versions.filter(pl.col("status") == "frozen").select("id", f_day="day").sort("f_day")
    thaws = (
        versions.filter((pl.col("prev") == "frozen") & (pl.col("status") == "active"))
        .select("id", t_day="day")
        .sort("t_day")
        .join_asof(freezes, left_on="t_day", right_on="f_day", by="id", check_sortedness=False)
    )
    assert thaws.height > 10
    days = (thaws["t_day"] - thaws["f_day"]).dt.total_days()
    assert days.min() >= 1 and days.max() <= 14


def test_expiry_cancels_and_physical_cards_are_reissued(big):
    final = big.final_state("cards")
    assert (final.filter(pl.col("status") != "canceled")["expiration_date"] > AS_OF).all()
    expired = final.filter(
        (pl.col("canceled_at").dt.date() == pl.col("expiration_date"))
        & (pl.col("status") == "canceled")
    )
    keys = ["account_id", "budget_id", "cardholder_user_id", "type", "spend_limit"]
    inserts = big.inserts("cards")
    successors = expired.select(*keys, "id", "canceled_at", "expiration_date").join(
        inserts.select(*keys, new_id="id", created_at="created_at", new_exp="expiration_date"),
        on=keys,
        how="left",
        nulls_equal=True,
    )
    replaced = successors.filter(pl.col("created_at") == pl.col("canceled_at"))
    physical = expired.filter(pl.col("type") == "physical")
    assert physical.height > 5 and replaced.height > 5
    assert replaced.filter(pl.col("type") == "virtual").height == 0  # virtual cards are not
    # Exactly the physical cards whose account was active at expiry are replaced; in a suspended
    # account the card is canceled without one.
    at_expiry = _at(
        physical.with_columns(created_at=pl.col("canceled_at")),
        "account_id",
        big.read("accounts"),
        a_status="status",
    )
    should = set(at_expiry.filter(pl.col("a_status") == "active")["id"])
    assert set(at_expiry["a_status"]) <= {"active", "suspended"}
    assert set(replaced["id"]) == should
    assert (replaced["new_id"] != replaced["id"]).all()
    assert (replaced["new_exp"] > replaced["expiration_date"]).all()


# --- calibration against the spec (cached scale-0.2 run) ----------------------------------------


def test_final_card_status_mix_is_close_to_the_spec(big):
    final = big.final_state("cards")
    dist = big.spec.platforms[PLATFORM].table("cards").column("status").distribution
    share = {k: v / final.height for k, v in final["status"].value_counts().iter_rows()}
    # About 4.6k cards, so sampling noise is under a point; frozen gets a tolerance of its own,
    # or a broken freeze (0% frozen) would pass.
    tolerance = {"active": 0.04, "frozen": 0.015, "canceled": 0.04}
    for status, target in dist.items():
        assert abs(share[status] - target) < tolerance[status], (status, share[status], target)


def test_children_per_account_follow_the_spec(big):
    accounts = big.final_state("accounts")
    closed = accounts.filter(pl.col("status") == "closed").height
    for table in ("budgets", "cards"):
        per_account = big.inserts(table).group_by("account_id").len()
        # Everyone gets a first one with their account (cards: unless no budget survives).
        assert per_account.height > 0.95 * accounts.height, table
    budgets_ = big.inserts("budgets").height / accounts.height
    cards = big.inserts("cards").height / accounts.height
    # Spec: 1 + poisson(2) = 3 each, minus delayed ones not yet due and closed accounts, plus
    # reissues for cards.
    assert 1.8 < budgets_ < 3.1, budgets_
    assert 1.8 < cards < 3.4, cards
    assert closed > 0
