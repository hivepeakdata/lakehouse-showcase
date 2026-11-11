"""users: the people of each new account, and the derived `is_active` flag.

Every account gets its team on its creation day: a poisson count (the spec's per_parent
distribution) whose mean is scaled by the entity's employee_count_band. A user's home account
is recorded in `world.new_user_homes` for the memberships generator; the table itself has no
account column.

`is_active` is derived (ADR 0003): false once the user has no active membership in an account
that isn't closed. Removals happen in the memberships table, which runs after users, so only the
end-of-day deriver can put the change in the same day's batch.
"""

from __future__ import annotations

from datetime import date

import numpy as np
import polars as pl

from expense_sim.config import UserParams
from expense_sim.emit import conform, empty_frame
from expense_sim.rng import uuid4_strings
from expense_sim.timeutil import MICROS_PER_DAY, epoch_days, timestamps_from_micros
from expense_sim.world import HOMES_SCHEMA, TableChanges, World


def _letters(names: np.ndarray) -> pl.Series:
    return pl.Series(names).str.to_lowercase().str.replace_all(r"[^a-z0-9]", "")


def _unique_emails(local: pl.Series, domain: pl.Series, existing: pl.Series) -> pl.Series:
    """`local@domain`, made unique within the batch and against `existing` by a numeric suffix.

    No randomness: the first holder keeps the plain address, later ones get 2, 3, ...
    """
    suffix = np.zeros(len(local), dtype=np.int64)
    while True:
        tag = pl.Series(np.where(suffix > 0, suffix.astype(str), ""))
        email = local + tag + "@" + domain
        bad = (~email.is_first_distinct() | email.is_in(existing.implode())).to_numpy()
        if not bad.any():
            return email
        suffix = np.where(bad, np.where(suffix == 0, 2, suffix + 1), suffix)


def create(world: World, day: date, rng: np.random.Generator) -> pl.DataFrame:
    table = world.platform.table("users")
    world.new_user_homes = pl.DataFrame(schema=HOMES_SCHEMA)
    accounts = world.emitted.get("accounts")
    if accounts is None or accounts.height == 0:
        return empty_frame(table)

    params = table.params_as(UserParams)
    dist = table.volume.per_parent.distribution  # poisson(mean) + offset, at least `min`
    bands = world.table_frame("business_entities").select("id", "employee_count_band")
    band = accounts.join(
        bands, left_on="business_entity_id", right_on="id", how="left", maintain_order="left"
    )["employee_count_band"]
    factor = np.array([params.band_factor[b] for b in band])
    counts = np.maximum(rng.poisson(dist.mean * factor) + int(dist.offset or 0), int(dist.min or 0))
    n = int(counts.sum())
    owner = np.repeat(np.arange(accounts.height), counts)

    # Joined between the account's creation and the end of that day; each account's users are in
    # joining order, so its first row is its first user (the admin, see memberships).
    created = accounts["created_at"].dt.epoch("us").to_numpy()[owner]
    day_end = (epoch_days(day) + 1) * MICROS_PER_DAY - 1
    joined_at = created + (rng.random(n) * (day_end - created)).astype(np.int64)
    joined_at = joined_at[np.lexsort((joined_at, owner))]
    created_at = timestamps_from_micros(joined_at)

    pools = world.pools
    first = pools.first_names[rng.integers(0, len(pools.first_names), n)]
    last = pools.last_names[rng.integers(0, len(pools.last_names), n)]
    slug = _letters(accounts["name"].to_numpy().astype("U")[owner])
    domain = slug.zip_with(slug.str.len_chars() > 0, pl.Series(["company"] * n)) + ".com"
    email = _unique_emails(
        _letters(first) + "." + _letters(last), domain, world.table_frame("users")["email"]
    )

    ids = uuid4_strings(rng, n)
    world.new_user_homes = pl.DataFrame(
        {"user_id": ids, "account_id": accounts["id"].to_numpy()[owner]}, schema=HOMES_SCHEMA
    )
    return conform(
        pl.DataFrame(
            {
                "id": ids,
                "first_name": first,
                "last_name": last,
                "email": email,
                "created_at": created_at,
                "is_active": np.ones(n, dtype=bool),
                "updated_at": created_at,
            }
        ),
        table,
    )


def derive(world: World, day: date, changes: dict[str, TableChanges]) -> pl.DataFrame:
    """Users whose `is_active` differs from "has an active membership in an account that isn't
    closed" (ADR 0003). Only users touched today can flip: those whose memberships were inserted
    or changed today, and members of accounts that closed today.

    `updated_at` is the time of the triggering event (ADR 0003, rule 2): the latest of today's
    membership events and account closures for that user. Users only go from active to inactive
    (new memberships belong to users created today), so the latest event is the one that ended
    the user's last active membership.
    """
    table = world.platform.table("users")
    memberships = world.table_frame("account_user_memberships")
    m_changes = changes["account_user_memberships"]
    closed_today = changes["accounts"].updated.filter(pl.col("status") == "closed")

    # Today's events per user: membership inserts/updates, and closures of their accounts.
    events = pl.concat(
        [
            pl.concat([m_changes.inserted, m_changes.updated]).select(
                "user_id", at=pl.col("updated_at")
            ),
            memberships.join(
                closed_today.select(account_id="id", at="closed_at"), on="account_id"
            ).select("user_id", "at"),
        ]
    )
    if events.height == 0:
        return empty_frame(table)
    trigger = events.group_by("user_id").agg(trigger_at=pl.col("at").max())

    # Authoritative columns only (rule 4): membership removed_at and account status.
    closed = world.table_frame("accounts").filter(pl.col("status") == "closed")["id"]
    has_active = (
        memberships.join(trigger.select("user_id"), on="user_id")
        .group_by("user_id")
        .agg(
            has_active=(
                pl.col("removed_at").is_null() & ~pl.col("account_id").is_in(closed.implode())
            ).any()
        )
    )
    flipped = (
        world.table_frame("users")
        .join(has_active, left_on="id", right_on="user_id")
        .filter(pl.col("is_active") != pl.col("has_active"))
        .join(trigger, left_on="id", right_on="user_id")
    )
    return (
        flipped.with_columns(is_active=pl.col("has_active"), updated_at=pl.col("trigger_at"))
        .select([c.name for c in table.columns])
        .sort("id")
    )
