"""Slice 2 tests: users, memberships, the account lifecycle and ADR 0003's derive phase.

Invariants covered (docs/simulator-design.md): 1 and 2 for the new tables, 5 (accounts part),
6, 7 and 11 on real lifecycle data. Rate and calibration checks use a larger run (scale 0.2).
"""

from __future__ import annotations

import inspect
from datetime import UTC, date, datetime

import polars as pl
import pytest

from expense_sim.config import UserParams
from expense_sim.generators import ADVANCERS, DERIVERS
from expense_sim.simulate import merge_derived
from expense_sim.world import TableChanges
from tests.conftest import PLATFORM, cached_run, do_run, modified_spec
from tests.invariants import BATCH_DAY, assert_primary_keys_valid, assert_update_timestamps

MEMBERSHIPS = "account_user_memberships"
SLICE2 = ["accounts", "users", MEMBERSHIPS]
AS_OF = date(2026, 11, 1)


@pytest.fixture(scope="module")
def big(request):
    return cached_run(request.config.cache, scale=0.2, stop_after="cards")


def _home_accounts(run) -> pl.DataFrame:
    """(user_id, home_account): a user's first membership is their home account."""
    m = run.inserts(MEMBERSHIPS).sort("created_at")
    return m.group_by("user_id").agg(home_account=pl.col("account_id").first())


# --- invariants 1, 2 ----------------------------------------------------------------------------


@pytest.mark.parametrize("table", SLICE2)
def test_inv1_primary_keys_unique_per_batch(run, table):
    pk = run.spec.platforms[PLATFORM].table(table).primary_key
    assert_primary_keys_valid(run.read(table), pk)


def test_inv2_membership_foreign_keys_resolve_and_parents_arrive_first(run):
    memberships = run.inserts(MEMBERSHIPS)
    for col, parent in (("account_id", "accounts"), ("user_id", "users")):
        first_seen = run.inserts(parent).select(
            pl.col("id").alias(col), BATCH_DAY.alias("parent_day")
        )
        joined = memberships.with_columns(day=BATCH_DAY).join(first_seen, on=col, how="left")
        assert joined["parent_day"].null_count() == 0, f"{col} dangling"
        assert (joined["parent_day"] <= joined["day"]).all(), f"{col} arrives after its child"


# --- invariant 5 (accounts part) ----------------------------------------------------------------


def test_inv5_closed_is_terminal_and_consistent(run):
    final = run.final_state("accounts")
    closed = final.filter(pl.col("status") == "closed")
    assert closed.height > 0
    assert closed["closed_at"].null_count() == 0
    assert (closed["closed_at"] == closed["status_changed_at"]).all()
    assert final.filter(pl.col("status") != "closed")["closed_at"].is_null().all()
    # Terminal: a closed version is the last version of its account.
    raw = (
        run.read("accounts")
        .sort("_extracted_at")
        .with_columns(pos=pl.int_range(pl.len()).over("id"))
    )
    last = raw.group_by("id").agg(last=pl.col("pos").max())
    closed_at_pos = raw.filter(pl.col("status") == "closed").select("id", "pos").join(last, on="id")
    assert (closed_at_pos["pos"] == closed_at_pos["last"]).all()


def test_inv5_no_child_activity_after_closed_at(run):
    closed = run.final_state("accounts").filter(pl.col("status") == "closed")
    m = run.final_state(MEMBERSHIPS).join(
        closed.select(account_id="id", closed_at="closed_at"), on="account_id"
    )
    assert m.height > 0
    assert (m["created_at"] <= m["closed_at"]).all(), "membership created after closure"
    assert (m["removed_at"].is_null() | (m["removed_at"] <= m["closed_at"])).all(), (
        "membership removed after closure"
    )
    users = run.final_state("users").select(user_id="id", user_created="created_at")
    home = _home_accounts(run).join(users, on="user_id")
    home = home.join(closed.select(home_account="id", closed_at="closed_at"), on="home_account")
    assert (home["user_created"] <= home["closed_at"]).all()


def test_account_lifecycle_events_follow_the_spec(big):
    versions = (
        big.read("accounts")
        .sort("id", "_extracted_at")
        .with_columns(
            prev_status=pl.col("status").shift(1).over("id"),
            prev_limit=pl.col("credit_limit").shift(1).over("id"),
        )
    )
    updates = versions.filter(pl.col("_op") == "update")
    transitions = set(updates.select("prev_status", "status").unique().iter_rows())
    allowed = {
        ("active", "suspended"),
        ("suspended", "active"),
        ("active", "closed"),
        ("suspended", "closed"),
        ("active", "active"),  # credit limit increase
    }
    assert transitions <= allowed, transitions - allowed
    assert {("active", "suspended"), ("suspended", "active"), ("active", "closed")} <= transitions

    # One change at a time: a status event never also moves the limit.
    status_events = updates.filter(pl.col("status") != pl.col("prev_status"))
    assert (status_events["credit_limit"] == status_events["prev_limit"]).all()

    # Increases: upward, only for active accounts older than 6 months, within the cap.
    raises = updates.filter(pl.col("credit_limit") != pl.col("prev_limit"))
    assert raises.height > 20
    assert (raises["credit_limit"] > raises["prev_limit"]).all()
    assert (raises["status"] == "active").all()
    age_days = (raises["updated_at"].dt.date() - raises["created_at"].dt.date()).dt.total_days()
    assert (age_days >= 183).all()
    cap = big.spec.platforms[PLATFORM].table("accounts").params.credit_limit.max
    assert (raises["credit_limit"] <= cap).all()
    assert (raises["credit_limit"].cast(pl.Int64) % 1000 == 0).all()


def test_suspensions_that_return_do_so_within_the_spec_window(big):
    events = (
        big.read("accounts")
        .sort("id", "_extracted_at")
        .with_columns(day=BATCH_DAY, prev_status=pl.col("status").shift(1).over("id"))
        .filter(pl.col("_op") == "update")
    )
    suspended = events.filter(pl.col("status") == "suspended").select("id", s_day="day")
    returned = (
        events.filter((pl.col("prev_status") == "suspended") & (pl.col("status") == "active"))
        .select("id", r_day="day")
        .sort("r_day")
        .join_asof(
            suspended.sort("s_day"),
            left_on="r_day",
            right_on="s_day",
            by="id",
            check_sortedness=False,
        )
    )
    assert returned.height >= 10
    days = (returned["r_day"] - returned["s_day"]).dt.total_days()
    assert days.min() >= 1 and days.max() <= 30
    # Roughly 70% of suspensions that had time to play out came back (the rest stay or close).
    settled = suspended.filter(pl.col("s_day") < date(2026, 9, 20))
    came_back = returned.join(settled, on=["id", "s_day"]).height
    assert 0.5 < came_back / settled.height < 0.9


def test_final_status_mix_is_close_to_the_spec(big):
    final = big.final_state("accounts")
    share = {k: v / final.height for k, v in final["status"].value_counts().iter_rows()}
    assert 0.07 < share["closed"] < 0.14  # spec: ~10%
    assert 0.015 < share["suspended"] < 0.05  # spec: ~3%
    assert share["active"] > 0.80


# --- users and memberships ----------------------------------------------------------------------


def test_every_account_gets_a_team_and_team_size_follows_the_bands(big):
    accounts = big.inserts("accounts")
    home = _home_accounts(big).group_by("home_account").len()
    assert home.height == accounts.height  # every account has at least one user
    assert 1.7 < home["len"].mean() < 2.7  # spec: mean ~2 users per account

    entities = big.final_state("business_entities").select("id", "employee_count_band")
    sized = home.join(
        accounts.select("id", "business_entity_id"), left_on="home_account", right_on="id"
    ).join(entities, left_on="business_entity_id", right_on="id")
    mean_by_band = dict(sized.group_by("employee_count_band").agg(pl.col("len").mean()).iter_rows())
    assert mean_by_band["1-10"] < mean_by_band["51-200"] < mean_by_band["1000+"]


def test_user_emails_are_unique_and_derived_from_the_account_name(big):
    users = big.inserts("users")
    assert users["email"].n_unique() == users.height
    assert users["email"].str.contains(r"^[a-z0-9]+\.[a-z0-9]+\d*@[a-z0-9]+\.com$").all()
    names = big.inserts("accounts").select(home_account="id", account_name="name")
    named = users.join(_home_accounts(big), left_on="id", right_on="user_id").join(
        names, on="home_account"
    )
    slug = named["account_name"].str.to_lowercase().str.replace_all(r"[^a-z0-9]", "")
    assert (named["email"].str.split("@").list.get(1) == slug + ".com").all()


def test_memberships_follow_spec_distributions(big):
    m = big.inserts(MEMBERSHIPS).sort("created_at")
    first = m.group_by("account_id", maintain_order=True).first()  # earliest membership per account
    assert (first["role"] == "admin").all()  # the first user of every account is its admin
    rest = m.join(first.select("id"), on="id", how="anti")
    shares = {k: v / rest.height for k, v in rest["role"].value_counts().iter_rows()}
    for role, expected in {"admin": 0.15, "cardholder": 0.75, "bookkeeper": 0.10}.items():
        assert abs(shares[role] - expected) < 0.03, (role, shares)
    users = big.inserts("users").height
    assert 0.002 < (m.height - users) / users < 0.012  # spec: ~0.5% of users join a second account


def test_second_memberships_join_an_open_account_from_an_earlier_day(big):
    m = big.inserts(MEMBERSHIPS)
    second = m.join(_home_accounts(big), on="user_id").filter(
        pl.col("account_id") != pl.col("home_account")
    )
    assert second.height > 5
    accounts = big.final_state("accounts").select(
        account_id="id", a_created="created_at", closed_at="closed_at"
    )
    second = second.join(accounts, on="account_id")
    assert (second["a_created"].dt.date() < second["created_at"].dt.date()).all()
    assert (second["closed_at"].is_null() | (second["closed_at"] > second["created_at"])).all()


# --- invariants 6 and 7 -------------------------------------------------------------------------


def _assert_admin_at_all_times(m: pl.DataFrame) -> None:
    """Replay admin memberships' creation (+1) and removal (-1) in time order per account."""
    admins = m.filter(pl.col("role") == "admin")
    events = pl.concat(
        [
            admins.select("account_id", at="created_at", delta=pl.lit(1)),
            admins.filter(pl.col("removed_at").is_not_null()).select(
                "account_id", at="removed_at", delta=pl.lit(-1)
            ),
        ]
    ).sort(["account_id", "at", "delta"], descending=[False, False, True])
    running = events.with_columns(n=pl.col("delta").cum_sum().over("account_id"))
    assert (running["n"] >= 1).all(), "an account was left without an active admin"
    assert running["account_id"].n_unique() == m["account_id"].n_unique(), "account has no admin"


def test_inv6_every_account_has_an_admin_at_all_times(run):
    m = run.final_state(MEMBERSHIPS)
    assert m["removed_at"].is_not_null().sum() > 0  # the rule is actually exercised
    assert set(run.final_state("accounts")["id"]) == set(m["account_id"])
    _assert_admin_at_all_times(m)
    assert m.select(pl.struct("account_id", "user_id").n_unique()).item() == m.height


def test_inv6_holds_on_the_larger_run(big):
    m = big.final_state(MEMBERSHIPS)
    _assert_admin_at_all_times(m)
    assert m.select(pl.struct("account_id", "user_id").n_unique()).item() == m.height


def test_inv6_check_fails_when_the_last_admin_is_removed(run):
    m = run.final_state(MEMBERSHIPS)
    victim = m.filter((pl.col("role") == "admin") & pl.col("removed_at").is_null()).head(1)
    broken = m.filter(pl.col("account_id") == victim["account_id"].item()).with_columns(
        removed_at=pl.when(pl.col("role") == "admin")
        .then(pl.col("created_at") + pl.duration(days=1))
        .otherwise(pl.col("removed_at"))
    )
    with pytest.raises(AssertionError):
        _assert_admin_at_all_times(broken)


def test_inv7_children_are_not_older_than_their_parents(run):
    m = run.final_state(MEMBERSHIPS)
    users = run.final_state("users").select(user_id="id", u_created="created_at")
    accounts = run.final_state("accounts").select(account_id="id", a_created="created_at")
    joined = m.join(users, on="user_id").join(accounts, on="account_id")
    assert (joined["created_at"] >= joined["u_created"]).all()
    assert (joined["created_at"] >= joined["a_created"]).all()
    home = _home_accounts(run).join(users, on="user_id")
    home = home.join(accounts.rename({"account_id": "home_account"}), on="home_account")
    assert (home["u_created"] >= home["a_created"]).all()
    assert (m["removed_at"].is_null() | (m["removed_at"] > m["created_at"])).all()


# --- invariant 11 and the ADR 0003 derive phase -------------------------------------------------


def test_inv11_updates_have_valid_timestamps(run):
    assert_update_timestamps(run.read("accounts"), "id")
    assert_update_timestamps(run.read("users"), "id", status_col=None)
    assert_update_timestamps(run.read(MEMBERSHIPS), "id", status_col=None)


def test_inv11_check_guards_status_changed_at(run):
    raw = run.read("accounts")
    update = raw.filter((pl.col("_op") == "update") & (pl.col("status") != "active")).head(1)
    assert update.height == 1
    previous = raw.filter(pl.col("id") == update["id"].item()).sort("_extracted_at").head(1)
    assert_update_timestamps(pl.concat([previous, update]), "id")  # the real pair passes

    stale = update.with_columns(status_changed_at=previous["status_changed_at"])
    with pytest.raises(AssertionError, match="status_changed_at"):
        assert_update_timestamps(pl.concat([previous, stale]), "id")  # status changed, stamp didn't

    moved = update.with_columns(
        status=previous["status"],
        status_changed_at=update["status_changed_at"] + pl.duration(seconds=1),
    )
    with pytest.raises(AssertionError, match="status_changed_at"):
        assert_update_timestamps(pl.concat([previous, moved]), "id")  # stamp moved, status didn't

    with pytest.raises(AssertionError, match="no updates"):
        assert_update_timestamps(previous, "id")


def _membership_ends(run) -> pl.DataFrame:
    """Each membership with `ended_at`: its removal, else its account's closure, else null."""
    closures = run.final_state("accounts").select(account_id="id", closed_at="closed_at")
    return (
        run.final_state(MEMBERSHIPS)
        .join(closures, on="account_id")
        .select("user_id", "created_at", ended_at=pl.coalesce("removed_at", "closed_at"))
    )


def test_derived_users_is_active_matches_memberships_every_day_it_could_change(big):
    """ADR 0003, rule 5: recompute the derived column from truth and compare it, at each user
    version, on each day a membership ends (removal or account closure) and in the final state.
    A user is active while they have a membership not removed, in an account not closed."""
    users = big.read("users")
    ends = _membership_ends(big)
    end_days = ends.filter(pl.col("ended_at").is_not_null()).select(
        "user_id", day=pl.col("ended_at").dt.date()
    )
    assert end_days.height > 50
    versions = users.select(user_id="id", day=BATCH_DAY)
    final = big.final_state("users").select(user_id="id", day=pl.lit(AS_OF))
    checks = pl.concat([end_days, versions, final]).unique()

    emitted = users.select(
        user_id="id", vday=BATCH_DAY, is_active="is_active", at="_extracted_at"
    ).sort("at")
    got = checks.sort("day").join_asof(
        emitted.sort("vday"),
        left_on="day",
        right_on="vday",
        by="user_id",
        strategy="backward",
        check_sortedness=False,
    )
    pairs = checks.join(ends, on="user_id")
    active_on_day = (pl.col("created_at").dt.date() <= pl.col("day")) & (
        pl.col("ended_at").is_null() | (pl.col("ended_at").dt.date() > pl.col("day"))
    )
    expected = pairs.group_by("user_id", "day").agg(expected=active_on_day.any())
    result = got.join(expected, on=["user_id", "day"])
    assert result.height == checks.height
    bad = result.filter(pl.col("is_active") != pl.col("expected"))
    assert bad.height == 0, bad.head()


def test_closing_an_account_deactivates_its_members(big):
    """Users whose memberships all end by closure (none removed) still become inactive."""
    m = big.final_state(MEMBERSHIPS)
    only_closed = (
        _membership_ends(big)
        .join(m.select("user_id", "removed_at"), on="user_id")
        .group_by("user_id")
        .agg(
            all_ended=pl.col("ended_at").is_not_null().all(),
            none_removed=pl.col("removed_at").is_null().all(),
        )
        .filter("all_ended", "none_removed")
    )
    assert only_closed.height > 20
    final = big.final_state("users").join(only_closed, left_on="id", right_on="user_id")
    assert not final["is_active"].any()


def test_users_updates_only_flip_is_active_on_the_triggering_day(big):
    users = big.read("users").sort("id", "_extracted_at")
    updates = users.filter(pl.col("_op") == "update").with_columns(
        prev=pl.col("is_active").shift(1).over("id")
    )
    assert updates.height > 50
    assert (updates["is_active"] != updates["prev"]).all()  # rule 7: no no-op updates
    assert not updates["is_active"].any()  # removal and closure are permanent: only true -> false
    # updated_at is when the user's last active membership ended: removal or closure (rule 2).
    last_end = _membership_ends(big).group_by("user_id").agg(ended_at=pl.col("ended_at").max())
    joined = updates.join(last_end, left_on="id", right_on="user_id")
    assert (joined["updated_at"] == joined["ended_at"]).all()


def test_derivers_take_no_randomness():
    for table, derive in DERIVERS.items():
        assert list(inspect.signature(derive).parameters) == ["world", "day", "changes"], table


# --- rule 3: one row per key per batch ----------------------------------------------------------


def test_merge_derived_keeps_op_and_never_repeats_a_key():
    def frame(ids, v):
        return pl.DataFrame({"id": ids, "v": v, "w": [0] * len(ids)})

    changes = TableChanges(
        inserted=frame(["i1", "i2"], [0, 0]),  # created today
        updated=frame(["u1"], [1]),  # advanced today
    )
    derived = pl.DataFrame({"id": ["i2", "u1", "n1"], "v": [9, 9, 9], "w": [5, 5, 5]})
    merged = merge_derived(changes, derived, "id")
    assert merged.inserted.sort("id").to_dicts() == [
        {"id": "i1", "v": 0, "w": 0},
        {"id": "i2", "v": 9, "w": 5},
    ]
    assert merged.updated.sort("id").to_dicts() == [
        {"id": "n1", "v": 9, "w": 5},
        {"id": "u1", "v": 9, "w": 5},
    ]
    assert merge_derived(changes, derived.head(0), "id") is changes


def test_row_advanced_and_derived_on_the_same_day_is_emitted_once(tmp_path, monkeypatch):
    """Through the real loop: a fake advance suspends an account at noon on the 15th, and a fake
    deriver upper-cases the name of every account changed today (updated or inserted). Each key
    appears once per batch, carries both changes, and keeps the right `_op`."""

    def advance(world, day, rng):
        current = world.table_frame("accounts")
        if day.day != 15 or current.is_empty():
            return current.head(0)
        noon = datetime(day.year, day.month, day.day, 12, tzinfo=UTC)
        one = current.sort("created_at").filter(pl.col("status") == "active").head(1)
        return one.with_columns(
            status=pl.lit("suspended"), status_changed_at=pl.lit(noon), updated_at=pl.lit(noon)
        )

    def derive(world, day, changes):
        c = changes["accounts"]
        touched = pl.concat([c.updated["id"], c.inserted["id"]])
        current = world.table_frame("accounts").filter(pl.col("id").is_in(touched.implode()))
        upper = current.with_columns(name=pl.col("name").str.to_uppercase())
        return upper.filter(upper["name"] != current["name"]).sort("id")

    monkeypatch.setitem(ADVANCERS, "accounts", advance)
    monkeypatch.setitem(DERIVERS, "accounts", derive)
    run = do_run(tmp_path, as_of=date(2021, 12, 31), scale=0.2, stop_after="cards")
    raw = run.read("accounts")
    assert_primary_keys_valid(raw, "id")  # one insert per key, one row per key per batch
    assert raw["name"].str.to_uppercase().eq(raw["name"]).sum() > 100  # derived inserts happened

    updates = raw.filter(pl.col("_op") == "update")
    advanced = updates.filter(pl.col("status") == "suspended")
    assert advanced.height > 3
    assert (advanced["name"] == advanced["name"].str.to_uppercase()).all()  # both changes landed
    # Rows inserted today were derived in place: the insert row itself is already upper-case.
    inserts = raw.filter(pl.col("_op") == "insert")
    assert (inserts["name"] == inserts["name"].str.to_uppercase()).all()
    assert inserts.height == run.final_state("accounts").height


# --- spec validation for the new params ---------------------------------------------------------


def test_user_band_factors_must_cover_the_employee_bands():
    def edit(table):
        factors = dict(table("users")["params"]["band_factor"])
        factors.pop("1000+")
        table("users")["params"]["band_factor"] = factors

    with pytest.raises(ValueError, match="band_factor keys"):
        modified_spec(edit)


@pytest.mark.parametrize(
    ("key", "value", "message"),
    [
        ("suspend_return_days", {"type": "uniform", "min": 0, "max": 30}, "suspend_return_days"),
        ("suspend_return_days", {"type": "uniform", "min": 1, "max": 30.5}, "whole-day"),
        ("suspend_return_days", {"type": "normal", "mean": 10, "sigma": 3}, "whole-day"),
        ("credit_increase_factor", {"type": "uniform", "min": 1.0, "max": 2.0}, "must be > 1"),
        ("close_hazard_per_day", 2, "less than or equal"),
    ],
)
def test_account_lifecycle_params_are_validated(key, value, message):
    def edit(table):
        table("accounts")["params"][key] = value

    with pytest.raises(ValueError, match=message):
        modified_spec(edit)


def test_user_params_are_typed(run):
    params = run.spec.platforms[PLATFORM].table("users").params_as(UserParams)
    assert params.band_factor["1000+"] > params.band_factor["1-10"]
