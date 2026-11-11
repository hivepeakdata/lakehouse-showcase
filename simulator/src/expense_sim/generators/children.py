"""Shared machinery for tables created per account on a schedule (budgets, cards).

Both tables follow the same pattern (spec `per_parent` with `delay_days`): when an account is
created, its children are scheduled, the first for the same day and the rest later. Each day the
items that have come due are created, subject to the account: a suspended account makes them
wait, a closed one drops them. Queues live in `world.pending[table]`.

All account and membership state is read from the current-state frames, which already include
today's changes from earlier tables (ADR 0003, phase 1), and never from derived columns.
"""

from __future__ import annotations

from datetime import date

import numpy as np
import polars as pl

from expense_sim.rng import sample_numeric
from expense_sim.timeutil import MICROS_PER_DAY, dates_from_epoch_days, epoch_days
from expense_sim.world import CHILD_PENDING_SCHEMA, World

MEMBERSHIPS = "account_user_memberships"


def schedule(world: World, table: str, rng: np.random.Generator, day: date) -> None:
    """Queue the children of the accounts created today: the first is due today, the rest after
    the spec's `delay_days` (at least a day later)."""
    new = world.emitted.get("accounts")
    if new is None or new.height == 0:
        return
    per_parent = world.platform.table(table).volume.per_parent
    counts = sample_numeric(rng, per_parent.distribution, new.height).astype(np.int64)
    total = int(counts.sum())
    owner = np.repeat(new["id"].to_numpy(), counts)
    ordinal = np.arange(total) - np.repeat(np.cumsum(counts) - counts, counts)
    delay = np.ceil(sample_numeric(rng, per_parent.delay_days, total)).astype(np.int64)
    due = dates_from_epoch_days(epoch_days(day) + np.where(ordinal == 0, 0, delay))
    queued = pl.DataFrame({"account_id": owner, "due_date": due}, schema=CHILD_PENDING_SCHEMA)
    world.pending[table] = pl.concat([world.pending[table], queued])


def take_ready(world: World, table: str, day: date) -> pl.DataFrame:
    """Due items whose account is active (`account_id`, `due_date`), in a fixed order.

    Items of a suspended account stay queued, those of a closed account are dropped. `<=` rather
    than `==`, so an item whose day was skipped is not lost.
    """
    queue = world.pending[table]
    if not (queue["due_date"] <= day).any():
        return queue.head(0)
    accounts = world.table_frame("accounts").select(account_id="id", status="status")
    due = queue.filter(pl.col("due_date") <= day).join(
        accounts, on="account_id", how="left", maintain_order="left"
    )
    waiting = due.filter(pl.col("status") == "suspended").select(queue.columns)
    world.pending[table] = pl.concat([queue.filter(pl.col("due_date") > day), waiting])
    return (
        due.filter(pl.col("status") == "active")
        .select(queue.columns)
        .sort("due_date", "account_id")
    )


def hold(world: World, table: str, items: pl.DataFrame) -> None:
    """Put due items back in the queue (e.g. no budget to issue a card against yet)."""
    if items.height:
        world.pending[table] = pl.concat([world.pending[table], items])


def active_members(world: World, role_weights: dict[str, float]) -> pl.DataFrame:
    """Candidates for `pick_one`: every active membership, weighted so that a role is chosen with
    its weight renormalized over the roles the account has, and members of a role are equally
    likely. Columns: account_id, user_id, member_created_at, w."""
    m = world.table_frame(MEMBERSHIPS).filter(pl.col("removed_at").is_null()).sort("id")
    return m.select(
        "account_id",
        "user_id",
        member_created_at="created_at",
        w=pl.col("role").replace_strict(role_weights, return_dtype=pl.Float64)
        / pl.len().over("account_id", "role"),
    )


def pick_one(account_ids: np.ndarray, u: np.ndarray, cands: pl.DataFrame) -> pl.DataFrame:
    """For each item, one candidate row of the item's account, chosen by weight `w` with the
    uniform draw `u`. `cands` has `account_id`, `w` > 0 and payload columns, in a fixed order.

    Returns one row per item, in item order, with the payload columns (all null for an item whose
    account has no candidate).
    """
    # The last candidate of an account gets exactly 1.0: cum_sum / sum can round to just below 1,
    # and a draw above it would match no candidate and drop the item.
    last = pl.int_range(pl.len()).over("account_id") == pl.len().over("account_id") - 1
    c = cands.with_columns(
        cum=pl.when(last)
        .then(1.0)
        .otherwise(pl.col("w").cum_sum().over("account_id") / pl.col("w").sum().over("account_id"))
    )
    items = pl.DataFrame({"item": np.arange(len(u)), "account_id": account_ids, "u": u})
    joined = items.join(c, on="account_id", how="left", maintain_order="left")
    chosen = (
        joined.filter(pl.col("cum").is_null() | (pl.col("cum") >= pl.col("u")))
        .sort("item", "cum", nulls_last=True)
        .unique("item", keep="first", maintain_order=True)
    )
    return chosen.drop("item", "account_id", "u", "w", "cum")


def creation_micros(day: date, lower: np.ndarray, u: np.ndarray) -> np.ndarray:
    """Creation times on `day`, uniform between `lower` (micros; clamped to the day) and the end
    of the day. `lower` carries what the child must not precede: its parents' creation or last
    change, so a child never appears before the state it depends on."""
    start = epoch_days(day) * MICROS_PER_DAY
    end = start + MICROS_PER_DAY - 1
    lo = np.clip(lower, start, end)
    return lo + (u * (end - lo)).astype(np.int64)


def epoch_micros(s: pl.Series) -> np.ndarray:
    return s.dt.epoch("us").to_numpy()
