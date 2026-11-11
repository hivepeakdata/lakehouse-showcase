"""budgets: spending limits of an account, created over its life and archived at the end.

`create` follows spec `per_parent` (see children.py): an account's first budget is created with
the account, the rest later while it is active. The owner is an active member drawn by role. A
budget's amount is a monthly amount, the account's expected monthly spend times a headroom draw
capped at the credit limit (ADR 0006), times its period's factor: the credit limit is revolving
(it applies per statement month), so a quarterly budget holds three months of it. Limits only go
up, so the monthly amount stays within it.

`advance` archives budgets: one-time budgets the day after `end_date`, recurring ones at a daily
hazard. Archiving is terminal. Budgets of a closed account are left as they were: they are
configuration, not payment instruments, so closure does not touch them (ADR 0004).
"""

from __future__ import annotations

from datetime import date

import numpy as np
import polars as pl

from expense_sim.config import BudgetParams
from expense_sim.emit import conform, empty_frame
from expense_sim.generators import children, spend
from expense_sim.money import cents_to_decimal, to_cents
from expense_sim.pools import BUDGET_NAMES
from expense_sim.rng import sample_categorical, sample_numeric, uuid4_strings
from expense_sim.timeutil import (
    MICROS_PER_DAY,
    dates_from_epoch_days,
    epoch_days,
    timestamps_from_micros,
)
from expense_sim.world import World

TABLE = "budgets"


def _unique_names(
    rng: np.random.Generator, account_ids: np.ndarray, taken: pl.Series
) -> np.ndarray:
    """A pool name per item, unique within its account: against `taken` ("account|name" keys)
    and within the batch, by moving to the next pool name and, once the pool has been used up, by
    a numeric suffix. Terminates because every attempt tries a name no earlier attempt did."""
    pool = np.array(BUDGET_NAMES)
    k = len(pool)
    start = rng.integers(0, k, len(account_ids))
    attempt = np.zeros(len(account_ids), dtype=np.int64)
    accounts = pl.Series(account_ids)
    while True:
        lap = attempt // k
        base = pool[(start + attempt) % k]
        names = np.where(lap > 0, np.char.add(np.char.add(base, " "), (lap + 1).astype(str)), base)
        keys = accounts + "|" + pl.Series(names)
        bad = (~keys.is_first_distinct() | keys.is_in(taken.implode())).to_numpy()
        if not bad.any():
            return names
        attempt = np.where(bad, attempt + 1, attempt)


def create(world: World, day: date, rng: np.random.Generator) -> pl.DataFrame:
    table = world.platform.table(TABLE)
    p = table.params_as(BudgetParams)
    children.schedule(world, TABLE, rng, day)
    ready = children.take_ready(world, TABLE, day)
    n = ready.height
    if n == 0:
        return empty_frame(table)

    # Draw for every ready item first, so the stream does not depend on who is held back.
    u_owner, u_time = rng.random(n), rng.random(n)
    period = sample_categorical(rng, table.column("period").distribution, n)
    duration = rng.integers(
        int(p.one_time_duration_days.min), int(p.one_time_duration_days.max) + 1, n
    )
    headroom = sample_numeric(rng, p.spend_headroom, n)

    account_ids = ready["account_id"].to_numpy()
    owner = children.pick_one(
        account_ids, u_owner, children.active_members(world, p.owner_role_weights)
    )
    acc = ready.join(
        world.table_frame("accounts").select("credit_limit", "updated_at", account_id="id"),
        on="account_id",
        how="left",
        maintain_order="left",
    )
    has_owner = owner["user_id"].is_not_null().to_numpy()
    children.hold(world, TABLE, ready.filter(~pl.Series(has_owner)))
    if not has_owner.any():
        return empty_frame(table)

    # Not before the account's last change nor the owner's membership.
    lower = np.maximum(
        children.epoch_micros(acc["updated_at"]),
        children.epoch_micros(owner["member_created_at"].fill_null(acc["updated_at"])),
    )
    micros = children.creation_micros(day, lower, u_time)
    credit_cents = (acc["credit_limit"] * 100).cast(pl.Int64).to_numpy()
    factor = np.array([p.period_amount_factor[k] for k in period.tolist()], dtype=np.int64)
    step = to_cents(np.full(n, p.amount_round_to))
    # At least one step, never above the (monthly) credit limit.
    expected = spend.expected_monthly_cents(world, account_ids)
    monthly = np.clip(np.rint(expected * headroom / step) * step, step, credit_cents)
    amount_cents = monthly.astype(np.int64) * factor

    keep = np.flatnonzero(has_owner)
    account_ids = account_ids[keep]
    taken = world.table_frame(TABLE).filter(
        pl.col("account_id").is_in(pl.Series(account_ids).implode())
    )
    taken_keys = taken["account_id"] + "|" + taken["name"]
    one_time = period[keep] == "one_time"
    start_days = micros[keep] // MICROS_PER_DAY
    created = timestamps_from_micros(micros[keep])
    df = pl.DataFrame(
        {
            "id": uuid4_strings(rng, len(keep)),
            "account_id": account_ids,
            "owner_user_id": owner["user_id"].to_numpy()[keep],
            "name": _unique_names(rng, account_ids, taken_keys),
            "period": period[keep],
            "amount": cents_to_decimal(amount_cents[keep]),
            "start_date": dates_from_epoch_days(start_days),
            "_end": dates_from_epoch_days(start_days + duration[keep]),
            "_one_time": one_time,
            "is_archived": np.zeros(len(keep), dtype=bool),
            "created_at": created,
            "updated_at": created,
        }
    ).with_columns(end_date=pl.when(pl.col("_one_time")).then(pl.col("_end")))
    return conform(df.drop("_end", "_one_time"), table)


def advance(world: World, day: date, rng: np.random.Generator) -> pl.DataFrame:
    """Budgets archived today, as full updated rows."""
    table = world.platform.table(TABLE)
    p = table.params_as(BudgetParams)
    closed = world.table_frame("accounts").filter(pl.col("status") == "closed")["id"]
    b = (
        world.table_frame(TABLE)
        .filter(~pl.col("is_archived") & ~pl.col("account_id").is_in(closed.implode()))
        .sort("id")  # sorted: draws below are by position
    )
    n = b.height
    if n == 0:
        return b
    hazard = rng.random(n) < p.archive_hazard_per_day
    offset = rng.integers(0, MICROS_PER_DAY, n)
    one_time = (b["period"] == "one_time").to_numpy()
    # The day after end_date; `>` rather than `==`, so a skipped day does not strand a budget.
    over = (pl.col("end_date") < day).fill_null(False)
    past_end = b.select(over).to_series().to_numpy()
    idx = np.flatnonzero(np.where(one_time, past_end, hazard))
    if len(idx) == 0:
        return b.head(0)
    at = timestamps_from_micros(epoch_days(day) * MICROS_PER_DAY + offset[idx])
    return b[idx].with_columns(is_archived=True, updated_at=at)
