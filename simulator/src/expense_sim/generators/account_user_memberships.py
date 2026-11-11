"""account_user_memberships: user-account links, and their removal.

`create` gives each new user a membership in their home account: an account's first user is its
admin, other roles come from the spec's distribution. A small share of new users also join a
second account that was created on an earlier day and isn't closed. `advance` removes memberships
at a daily hazard, never the last active admin of an account and never in a closed account
(closing an account is not child activity, so its memberships stay as they were).
"""

from __future__ import annotations

from datetime import date

import numpy as np
import polars as pl

from expense_sim.config import MembershipParams
from expense_sim.emit import conform, empty_frame
from expense_sim.rng import sample_categorical, uuid4_strings
from expense_sim.timeutil import MICROS_PER_DAY, epoch_days, timestamps_from_micros
from expense_sim.world import World

TABLE = "account_user_memberships"


def create(world: World, day: date, rng: np.random.Generator) -> pl.DataFrame:
    table = world.platform.table(TABLE)
    homes, users = world.new_user_homes, world.emitted.get("users")
    if homes.height == 0 or users is None:
        return empty_frame(table)
    roles = table.column("role").distribution
    joined = users.select("id", "created_at").join(
        homes, left_on="id", right_on="user_id", maintain_order="left"
    )
    n = joined.height

    # The first user of an account is its admin (the person who signed up), which guarantees the
    # "at least one admin" rule; everyone else draws from the spec's role distribution.
    role = sample_categorical(rng, roles, n)
    first_of_account = pl.Series(joined["account_id"]).is_first_distinct().to_numpy()
    role = np.where(first_of_account, "admin", role)
    account_id = joined["account_id"].to_numpy()
    user_id = joined["id"].to_numpy()
    created_at = joined["created_at"]

    # Second memberships: other accounts from earlier days that are still open.
    params = table.params_as(MembershipParams)
    second = rng.random(n) < params.second_membership_rate
    k = int(second.sum())
    open_accounts = (
        world.table_frame("accounts")
        .filter((pl.col("status") != "closed") & (pl.col("created_at").dt.date() < day))
        .sort("id")["id"]
        .to_numpy()
    )
    if k and len(open_accounts):
        target = open_accounts[rng.integers(0, len(open_accounts), k)]
        role = np.concatenate([role, sample_categorical(rng, roles, k)])
        account_id = np.concatenate([account_id, target])
        user_id = np.concatenate([user_id, user_id[second]])
        created_at = pl.concat([created_at, created_at.filter(pl.Series(second))])

    return conform(
        pl.DataFrame(
            {
                "id": uuid4_strings(rng, len(user_id)),
                "account_id": account_id,
                "user_id": user_id,
                "role": role,
                "created_at": created_at,
                "removed_at": pl.Series([None] * len(user_id), dtype=created_at.dtype),
                "updated_at": created_at,
            }
        ),
        table,
    )


def advance(world: World, day: date, rng: np.random.Generator) -> pl.DataFrame:
    """Memberships removed today, as full updated rows."""
    table = world.platform.table(TABLE)
    params = table.params_as(MembershipParams)
    m = world.table_frame(TABLE).sort("id")  # sorted: draws below are by position
    n = m.height
    if n == 0:
        return m
    hazard = rng.random(n) < params.removal_hazard_per_day
    offset = rng.integers(0, MICROS_PER_DAY, n)

    closed = world.table_frame("accounts").filter(pl.col("status") == "closed")["id"]
    active = (m["removed_at"].is_null() & ~m["account_id"].is_in(closed.implode())).to_numpy()
    candidate = active & hazard
    if not candidate.any():
        return m.head(0)

    # Keep one active admin per account: of the admins drawn for removal, only as many as leave
    # at least one admin standing are removed (in id order).
    is_admin = (m["role"] == "admin").to_numpy()
    blocked = (
        m.select("account_id")
        .with_columns(
            admin_active=pl.Series(active & is_admin),
            drawn_admin=pl.Series(candidate & is_admin),
        )
        .with_columns(
            admins_left=pl.col("admin_active").sum().over("account_id"),
            rank=pl.col("drawn_admin").cast(pl.Int64).cum_sum().over("account_id"),
        )
        .select(pl.col("drawn_admin") & (pl.col("rank") > pl.col("admins_left") - 1))
        .to_series()
        .to_numpy()
    )
    idx = np.flatnonzero(candidate & ~blocked)
    if len(idx) == 0:
        return m.head(0)
    at = timestamps_from_micros(epoch_days(day) * MICROS_PER_DAY + offset[idx])
    return m[idx].with_columns(removed_at=at, updated_at=at)
