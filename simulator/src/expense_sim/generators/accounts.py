"""accounts (creation only; lifecycle arrives in slice 2).

Accounts come from two sources on any day:
- the first account of every business entity created today;
- additional accounts whose scheduled day has arrived (queued in `world.pending_accounts`
  when the entity was created, from the spec's per_parent distribution and delay_days).

New accounts are all `active`; status changes are lifecycle events (slice 2).
"""

from __future__ import annotations

import math
from datetime import date, timedelta

import numpy as np
import polars as pl

from expense_sim.config import AccountParams
from expense_sim.emit import conform, empty_frame
from expense_sim.money import cents_to_decimal, to_cents
from expense_sim.pools import SECOND_ACCOUNT_TAGS
from expense_sim.rng import sample_categorical, sample_numeric, uuid4_strings
from expense_sim.timeutil import random_timestamps_on
from expense_sim.world import PENDING_SCHEMA, World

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
    world.pending_accounts = pl.concat([world.pending_accounts, pending])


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
    due = world.pending_accounts.filter(is_due)
    world.pending_accounts = world.pending_accounts.filter(~is_due)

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
    credit = sample_numeric(rng, table.column("credit_limit").distribution, n)

    df = pl.DataFrame(
        {
            "id": uuid4_strings(rng, n),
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
