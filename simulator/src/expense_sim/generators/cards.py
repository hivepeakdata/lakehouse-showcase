"""cards: issuing, lifecycle, expiry and the cascade (ADR 0004).

`create` issues cards on the same schedule as budgets (children.py): the first with the account,
the rest later. A card is issued only to an active member of an active account, against a budget
that is not archived, never before the state it depends on. It also issues the replacements of
physical cards that `advance` canceled at expiry (`world.card_reissues`).

`advance` holds the random events of the card itself: freeze, unfreeze, cancel, and expiry on
`expiration_date`. It acts only on cards whose account is open, whose cardholder is still a
member and whose budget is not archived (judged on the day's phase 1 state). Every other active
or frozen card belongs to the cascade, so the two writers of `status` and `canceled_at` never
touch the same card on the same day.

`derive` is the cascade, a fixed consequence of other tables: an active or frozen card is
canceled when its account closes, its cardholder's membership is removed or its budget is
archived, at the time of the event.
"""

from __future__ import annotations

from datetime import date, timedelta

import numpy as np
import polars as pl

from expense_sim.config import BudgetParams, CardParams
from expense_sim.emit import conform, empty_frame
from expense_sim.generators import children, spend
from expense_sim.money import cents_to_decimal, to_cents
from expense_sim.rng import sample_categorical, sample_numeric, uuid4_strings
from expense_sim.timeutil import MICROS_PER_DAY, UTC_US, epoch_days, timestamps_from_micros
from expense_sim.world import UNFREEZES_SCHEMA, TableChanges, World

TABLE = "cards"
LIVE = ["active", "frozen"]


def _expiration(created: pl.Series, years: int) -> pl.Series:
    """The last day of the month, `years` after the creation date."""
    return created.dt.date().dt.offset_by(f"{12 * years}mo").dt.month_end()


def _last_four(rng: np.random.Generator, n: int) -> np.ndarray:
    return np.char.zfill(rng.integers(0, 10_000, n).astype(str), 4)


def _reissue(world: World, rng: np.random.Generator, p: CardParams) -> pl.DataFrame:
    """New cards for the old ones canceled at expiry: same account, budget, cardholder, type and
    spend limit; new id, last four and expiration date; issued at the moment of cancellation."""
    old = world.card_reissues
    n = old.height
    if n == 0:
        return old
    created = old["canceled_at"]
    return old.with_columns(
        id=pl.Series(uuid4_strings(rng, n)),
        status=pl.lit("active"),
        last_four=pl.Series(_last_four(rng, n)),
        expiration_date=_expiration(created, p.expiry_years),
        created_at=created,
        canceled_at=pl.lit(None, dtype=UTC_US),
        updated_at=created,
    )


def _issue(world: World, day: date, rng: np.random.Generator, table, p: CardParams) -> pl.DataFrame:
    children.schedule(world, TABLE, rng, day)
    ready = children.take_ready(world, TABLE, day)
    n = ready.height
    if n == 0:
        return empty_frame(table)

    # Draw for every ready item first, so the stream does not depend on who is held back.
    u_budget, u_holder, u_time = rng.random(n), rng.random(n), rng.random(n)
    kind = sample_categorical(rng, table.column("type").distribution, n)
    headroom = sample_numeric(rng, p.spend_headroom, n)
    limited = rng.random(n) >= table.column("spend_limit").null_rate
    last_four, ids = _last_four(rng, n), uuid4_strings(rng, n)

    account_ids = ready["account_id"].to_numpy()
    budgets = (
        world.table_frame("budgets")
        .filter(~pl.col("is_archived"))
        .sort("id")
        .select(
            "account_id",
            "amount",
            "period",
            budget_id="id",
            budget_created_at="created_at",
            w=pl.lit(1.0),
        )
    )
    budget = children.pick_one(account_ids, u_budget, budgets)
    holder = children.pick_one(
        account_ids, u_holder, children.active_members(world, p.cardholder_role_weights)
    )
    ok = (budget["budget_id"].is_not_null() & holder["user_id"].is_not_null()).to_numpy()
    children.hold(world, TABLE, ready.filter(~pl.Series(ok)))  # e.g. every budget is archived
    if not ok.any():
        return empty_frame(table)

    acc = ready.join(
        world.table_frame("accounts").select("updated_at", account_id="id"),
        on="account_id",
        how="left",
        maintain_order="left",
    )
    # Not before the account's last change, the budget, nor the cardholder's membership.
    lower = np.maximum.reduce(
        [
            children.epoch_micros(acc["updated_at"]),
            children.epoch_micros(budget["budget_created_at"].fill_null(acc["updated_at"])),
            children.epoch_micros(holder["member_created_at"].fill_null(acc["updated_at"])),
        ]
    )
    keep = np.flatnonzero(ok)
    created = timestamps_from_micros(children.creation_micros(day, lower, u_time)[keep])
    # spend_limit applies per budget period (ADR 0005): the account's expected monthly spend times
    # a headroom draw, capped at the budget's monthly amount, times the period's factor (ADR 0006),
    # so it never exceeds the budget amount. Null = limited only by the budget.
    factors = world.platform.table("budgets").params_as(BudgetParams).period_amount_factor
    factor = (
        budget["period"]
        .replace_strict(factors, default=1, return_dtype=pl.Int64)
        .fill_null(1)
        .to_numpy()
    )
    monthly = (budget["amount"] * 100).cast(pl.Int64).fill_null(0).to_numpy() // factor
    step = int(to_cents(np.array([p.spend_limit_round_to]))[0])
    expected = spend.expected_monthly_cents(world, account_ids)
    card_monthly = np.maximum(np.rint(expected * headroom / step) * step, step).astype(np.int64)
    card_monthly = np.minimum(card_monthly, monthly)
    limit = cents_to_decimal((card_monthly * factor)[keep])
    df = pl.DataFrame(
        {
            "id": ids[keep],
            "account_id": account_ids[keep],
            "budget_id": budget["budget_id"].to_numpy()[keep],
            "cardholder_user_id": holder["user_id"].to_numpy()[keep],
            "type": kind[keep],
            "status": np.full(len(keep), "active"),
            "spend_limit": limit.set(pl.Series(~limited[keep]), None),
            "last_four": last_four[keep],
            "expiration_date": _expiration(created, p.expiry_years),
            "created_at": created,
            "canceled_at": pl.Series([None] * len(keep), dtype=UTC_US),
            "updated_at": created,
        }
    )
    return conform(df, table)


def create(world: World, day: date, rng: np.random.Generator) -> pl.DataFrame:
    table = world.platform.table(TABLE)
    p = table.params_as(CardParams)
    reissued = _reissue(world, rng, p)
    issued = _issue(world, day, rng, table, p)
    return conform(
        pl.concat([conform(reissued, table), issued]) if reissued.height else issued, table
    )


def advance(world: World, day: date, rng: np.random.Generator) -> pl.DataFrame:
    """Cards that froze, thawed, were canceled or expired today, as full updated rows.

    Reads authoritative state only: accounts, memberships and budgets after today's changes
    (phase 1), never `status` of a table that is itself derived. A card whose account is closed,
    whose cardholder was removed or whose budget is archived is the cascade's, not ours.
    """
    table = world.platform.table(TABLE)
    p = table.params_as(CardParams)
    cards = world.table_frame(TABLE).filter(pl.col("status").is_in(LIVE)).sort("id")
    n = cards.height
    if n == 0:
        return cards

    returns = world.card_unfreezes
    world.card_unfreezes = returns.filter(pl.col("return_date") > day)
    due = returns.filter(pl.col("return_date") <= day)  # `<=`: a skipped day is not lost
    is_due = cards["id"].is_in(due["card_id"].implode()).to_numpy()

    ctx = (
        cards.join(
            world.table_frame("accounts")
            .select(
                "status", account_id="id", account_status="status", account_updated_at="updated_at"
            )
            .drop("status"),
            on="account_id",
            how="left",
            maintain_order="left",
        )
        .join(
            world.table_frame("budgets").select(budget_id="id", budget_archived="is_archived"),
            on="budget_id",
            how="left",
            maintain_order="left",
        )
        .join(
            world.table_frame("account_user_memberships")
            .filter(pl.col("removed_at").is_not_null())
            .select("account_id", cardholder_user_id="user_id", removed=pl.lit(True)),
            on=["account_id", "cardholder_user_id"],
            how="left",
            maintain_order="left",
        )
    )
    eligible = (
        (ctx["account_status"] != "closed") & ~ctx["budget_archived"] & ctx["removed"].is_null()
    ).to_numpy()

    u = rng.random((n, 3))
    offset = rng.integers(0, MICROS_PER_DAY, n)
    thaw_u = rng.random(n)
    thaw_days = rng.integers(int(p.unfreeze_days.min), int(p.unfreeze_days.max) + 1, n)

    kind = ctx["type"]
    cancel_hazard = kind.replace_strict(p.cancel_hazard_per_day, return_dtype=pl.Float64).to_numpy()
    reissue_share = kind.replace_strict(
        p.reissue_on_expiry_share, return_dtype=pl.Float64
    ).to_numpy()
    status = ctx["status"].to_numpy()
    expired = eligible & (ctx["expiration_date"] <= day).to_numpy()  # expiry beats the hazards
    cancel = eligible & ~expired & (u[:, 0] < cancel_hazard)
    open_ = eligible & ~expired & ~cancel
    freeze = open_ & (status == "active") & (u[:, 1] < p.freeze_hazard_per_day)
    thaw = open_ & (status == "frozen") & is_due
    canceled = expired | cancel

    # A freeze that ends by itself is queued; the rest stay frozen until canceled.
    freeze_idx = np.flatnonzero(freeze)
    thaws = freeze_idx[thaw_u[freeze_idx] < p.unfreeze_share]
    queued = pl.DataFrame(
        {
            "card_id": cards["id"].to_numpy()[thaws],
            "return_date": [day + timedelta(days=int(d)) for d in thaw_days[thaws]],
        },
        schema=UNFREEZES_SCHEMA,
    )
    world.card_unfreezes = pl.concat([world.card_unfreezes, queued])

    # An expiry is not before the account's last change today, so a replacement is never issued
    # before the account became active again.
    micros = epoch_days(day) * MICROS_PER_DAY + offset
    account_at = children.epoch_micros(ctx["account_updated_at"])
    micros = np.where(expired, np.maximum(micros, account_at), micros)
    at = timestamps_from_micros(micros)

    idx = np.flatnonzero(canceled | freeze | thaw)
    world.card_reissues = pl.DataFrame()
    if len(idx) == 0:
        return cards.head(0)
    new_status = np.select([canceled[idx], freeze[idx]], ["canceled", "frozen"], default="active")
    out = cards[idx].with_columns(
        status=pl.Series(new_status),
        canceled_at=pl.when(pl.Series(canceled[idx])).then(at[idx]).otherwise(None),
        updated_at=at[idx],
    )
    # Physical cards replace themselves at expiry (only into an active account).
    replace = expired & (u[:, 2] < reissue_share) & (ctx["account_status"] == "active").to_numpy()
    world.card_reissues = out.filter(pl.Series(replace[idx]))
    return out


def derive(world: World, day: date, changes: dict[str, TableChanges]) -> pl.DataFrame:
    """The cascade (ADR 0004): active or frozen cards whose account closed, whose cardholder's
    membership was removed or whose budget was archived today. Stored columns only (ADR 0003,
    rule 4). `canceled_at = updated_at =` the triggering event's time; when several events
    happened today, the earliest, the one that first made the card invalid."""
    table = world.platform.table(TABLE)
    live = world.table_frame(TABLE).filter(pl.col("status").is_in(LIVE))
    if live.height == 0:
        return empty_frame(table)
    closed = changes["accounts"].updated.filter(pl.col("status") == "closed")
    removed = changes["account_user_memberships"].updated.filter(pl.col("removed_at").is_not_null())
    archived = changes["budgets"].updated.filter(pl.col("is_archived"))
    events = pl.concat(
        [
            live.join(closed.select(account_id="id", at="closed_at"), on="account_id").select(
                "id", "at"
            ),
            live.join(
                removed.select("account_id", cardholder_user_id="user_id", at="removed_at"),
                on=["account_id", "cardholder_user_id"],
            ).select("id", "at"),
            live.join(archived.select(budget_id="id", at="updated_at"), on="budget_id").select(
                "id", "at"
            ),
        ]
    )
    if events.height == 0:
        return empty_frame(table)
    trigger = events.group_by("id").agg(at=pl.col("at").min())
    return (
        live.join(trigger, on="id")
        .with_columns(status=pl.lit("canceled"), canceled_at=pl.col("at"), updated_at=pl.col("at"))
        .select([c.name for c in table.columns])
        .sort("id")
    )
