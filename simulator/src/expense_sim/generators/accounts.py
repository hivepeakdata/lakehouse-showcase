"""accounts: creation and lifecycle.

Accounts come from two sources on any day:
- the first account of every business entity created today;
- additional accounts whose scheduled day has arrived (queued in `world.pending["accounts"]`
  when the entity was created, from the spec's per_parent distribution and delay_days).

New accounts are all `active`. Each one's purchase intensity is drawn at creation (spend.py) and
its credit limit is underwritten from the expected monthly spend: expected spend x a headroom draw
(ADR 0006). `advance` then moves open accounts through the lifecycle with
daily hazards from the spec's params: active -> suspended (which may end by itself within days),
active|suspended -> closed (terminal), and occasional credit limit increases. An account has at
most one event per day, so one row per key per batch; its `updated_at` is the event's time.
"""

from __future__ import annotations

import math
from datetime import date, timedelta

import numpy as np
import polars as pl

from expense_sim.config import AccountParams
from expense_sim.emit import conform, empty_frame
from expense_sim.generators import spend
from expense_sim.money import cents_to_decimal, to_cents
from expense_sim.pools import SECOND_ACCOUNT_TAGS
from expense_sim.rng import sample_categorical, sample_numeric, uuid4_strings
from expense_sim.timeutil import (
    MICROS_PER_DAY,
    epoch_days,
    random_timestamps_on,
    timestamps_from_micros,
)
from expense_sim.world import PENDING_SCHEMA, RETURNS_SCHEMA, World

_LEGAL_SUFFIX_RE = r",\s[^,]+$"


def _trade_name(
    rng: np.random.Generator, base_names: np.ndarray, shorten_rate: float
) -> np.ndarray:
    """Display name: the legal name without its suffix, sometimes shortened to its first words."""
    words = np.char.partition(base_names, " ")  # (n, 3): first word, sep, rest
    shorten = (rng.random(len(base_names)) < shorten_rate) & (words[:, 2] != "")
    return np.where(shorten, words[:, 0], base_names)


def _schedule_extra_accounts(
    world: World,
    rng: np.random.Generator,
    day: date,
    entities: pl.DataFrame,
    base_names: np.ndarray,
) -> None:
    per_parent = world.platform.table("accounts").volume.per_parent
    counts = sample_categorical(rng, per_parent.distribution, entities.height).astype(np.int64)
    extra = counts - 1
    if not extra.any():
        return
    owner = np.repeat(np.arange(entities.height), extra)
    ordinal = np.concatenate([np.arange(1, e + 1) for e in extra[extra > 0]])
    delay = sample_numeric(rng, per_parent.delay_days, len(owner))
    due = [day + timedelta(days=math.ceil(d)) for d in delay]
    ids = entities["id"].to_numpy()
    pending = pl.DataFrame(
        {
            "business_entity_id": ids[owner],
            "base_name": base_names[owner],
            "ordinal": ordinal,
            "due_date": due,
        },
        schema=PENDING_SCHEMA,
    )
    world.pending["accounts"] = pl.concat([world.pending["accounts"], pending])


def create(world: World, day: date, rng: np.random.Generator) -> pl.DataFrame:
    table = world.platform.table("accounts")
    entities = world.emitted.get("business_entities")
    if entities is None or entities.height == 0:
        first = pl.DataFrame(schema={"business_entity_id": pl.String, "base_name": pl.String})
    else:
        base = entities["legal_name"].str.replace(_LEGAL_SUFFIX_RE, "").to_numpy()
        first = pl.DataFrame({"business_entity_id": entities["id"], "base_name": base})
        _schedule_extra_accounts(world, rng, day, entities, base)

    # `<=`, not `==`: an account whose day was skipped (e.g. a missed `day` run) is not lost.
    is_due = pl.col("due_date") <= day
    due = world.pending["accounts"].filter(is_due)
    world.pending["accounts"] = world.pending["accounts"].filter(~is_due)

    n_first, n_due = first.height, due.height
    n = n_first + n_due
    if n == 0:
        return empty_frame(table)

    entity_ids = np.concatenate(
        [first["business_entity_id"].to_numpy(), due["business_entity_id"].to_numpy()]
    )
    base_names = np.concatenate(
        [first["base_name"].to_numpy(), due["base_name"].to_numpy()]
    ).astype("U")
    names = _trade_name(rng, base_names, table.params_as(AccountParams).trade_name_shorten_rate)
    tags = rng.choice(SECOND_ACCOUNT_TAGS, size=n)
    is_extra = np.arange(n) >= n_first
    names = np.where(is_extra, np.char.add(np.char.add(names, " "), tags), names)

    created_at = random_timestamps_on(rng, day, n)
    ids = uuid4_strings(rng, n)
    p = table.params_as(AccountParams)
    expected = spend.register(world, rng, ids, entity_ids)
    headroom = sample_numeric(rng, p.credit_headroom, n)
    b = p.credit_limit
    credit = np.clip(np.rint(expected * headroom / b.round_to) * b.round_to, b.min, b.max)

    df = pl.DataFrame(
        {
            "id": ids,
            "business_entity_id": entity_ids,
            "name": names,
            "created_at": created_at,
            "status": np.full(n, "active"),
            "status_changed_at": created_at,
            "closed_at": pl.Series([None] * n, dtype=pl.Datetime("us", "UTC")),
            "credit_limit": cents_to_decimal(to_cents(credit)),
            "updated_at": created_at,
        }
    )
    return conform(df, table)


def advance(world: World, day: date, rng: np.random.Generator) -> pl.DataFrame:
    """Accounts whose status or credit limit changed today, as full updated rows.

    Reads `status` (authoritative), never derived columns. Accounts created today are not in the
    frame yet (advance runs before create), so every event is on a later day than creation.
    """
    table = world.platform.table("accounts")
    p = table.params_as(AccountParams)
    acc = world.table_frame("accounts").sort("id")  # sorted: draws below are by position
    n = acc.height
    if n == 0:
        return acc
    status = acc["status"].to_numpy().astype("U")
    u = rng.random((n, 3))
    offset = rng.integers(0, MICROS_PER_DAY, n)

    returns = world.suspension_returns
    world.suspension_returns = returns.filter(pl.col("return_date") > day)
    due = returns.filter(pl.col("return_date") <= day)  # `<=`: a skipped day is not lost
    is_due = acc["id"].is_in(due["account_id"].implode()).to_numpy()

    active, suspended = status == "active", status == "suspended"
    close = (active | suspended) & (u[:, 0] < p.close_hazard_per_day)
    suspend = ~close & active & (u[:, 1] < p.suspend_hazard_per_day)
    reactivate = ~close & suspended & is_due
    min_created = day - timedelta(days=p.credit_increase_min_age_days)
    old_enough = (acc["created_at"].dt.date() <= min_created).to_numpy()
    grow = ~close & ~suspend & active & old_enough & (u[:, 2] < p.credit_increase_hazard_per_day)

    # Credit increases: new limit = old * factor, on the same rounding and cap as at creation.
    credit = p.credit_limit
    old_cents = (acc["credit_limit"] * 100).cast(pl.Int64).to_numpy()
    new_cents = old_cents.copy()
    grow_idx = np.flatnonzero(grow)
    if len(grow_idx):
        factor = sample_numeric(rng, p.credit_increase_factor, len(grow_idx))
        raised = np.rint(old_cents[grow_idx] / 100 * factor / credit.round_to) * credit.round_to
        new_cents[grow_idx] = to_cents(np.minimum(raised, credit.max))
    grow &= new_cents > old_cents  # at the cap: no change, so no update row (ADR 0003, rule 7)

    # A suspension that returns by itself is queued; the rest stay until the account closes.
    suspend_idx = np.flatnonzero(suspend)
    if len(suspend_idx):
        returns_by_itself = rng.random(len(suspend_idx)) < p.suspend_return_share
        # Whole days, uniform over [min, max] inclusive (validated in AccountParams).
        r = p.suspend_return_days
        days = rng.integers(int(r.min), int(r.max) + 1, len(suspend_idx))
        queued = pl.DataFrame(
            {
                "account_id": acc["id"].to_numpy()[suspend_idx[returns_by_itself]],
                "return_date": [day + timedelta(days=int(d)) for d in days[returns_by_itself]],
            },
            schema=RETURNS_SCHEMA,
        )
        world.suspension_returns = pl.concat([world.suspension_returns, queued])

    status_event = close | suspend | reactivate
    idx = np.flatnonzero(status_event | grow)
    if len(idx) == 0:
        return acc.head(0)
    at = timestamps_from_micros(epoch_days(day) * MICROS_PER_DAY + offset[idx])
    new_status = np.select(
        [close[idx], suspend[idx], reactivate[idx]],
        ["closed", "suspended", "active"],
        default=status[idx],
    )
    return acc[idx].with_columns(
        status=pl.Series(new_status),
        status_changed_at=pl.when(pl.Series(status_event[idx]))
        .then(at)
        .otherwise(pl.col("status_changed_at")),
        closed_at=pl.when(pl.Series(close[idx])).then(at).otherwise(pl.col("closed_at")),
        credit_limit=cents_to_decimal(new_cents[idx]),
        updated_at=at,
    )
