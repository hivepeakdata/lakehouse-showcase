"""transactions: purchases, limit enforcement, settlement and refunds (ADR 0005).

`create` has three steps each day (an account's purchase intensity was drawn when the account was
created, see spend.py):

1. find the usable cards (active card, active account, budget not archived, cardholder still a
   member), read from phase 1 state so a card the cascade will cancel later today is already
   excluded (ADR 0003, rule 6);
2. draw purchases per account (Poisson, plus a forced first purchase) and due refunds, and give
   each a card, merchant, amount, optional foreign-currency amount and authorization time;
3. check the day's purchases against the budget and card period limits in `authorized_at` order
   (ADR 0005). Every transaction is inserted `pending`; the settlement it will get (cleared, or
   canceled for a purchase that broke a limit) is queued in `world.txn_resolutions`.

`advance` settles the queue: the transaction's status and `updated_at` change at a random time on
its due day, and a cleared purchase may queue a refund (`world.pending["refunds"]`).
"""

from __future__ import annotations

import calendar
from datetime import date

import numpy as np
import polars as pl

from expense_sim.config import TransactionParams
from expense_sim.emit import conform, empty_frame
from expense_sim.generators import children, spend
from expense_sim.money import cents_to_decimal, to_cents
from expense_sim.rng import uuid4_strings
from expense_sim.timeutil import (
    MICROS_PER_DAY,
    UTC_US,
    dates_from_epoch_days,
    epoch_days,
    timestamps_from_micros,
)
from expense_sim.world import PERIOD_SPEND_SCHEMA, RESOLUTIONS_SCHEMA, World

TABLE = "transactions"


def _calendar_periods(day: date) -> dict[str, tuple[date, date]]:
    """Start and end (inclusive) of the UTC month, quarter and year that contain `day`."""
    last = calendar.monthrange(day.year, day.month)[1]
    q_first = 3 * ((day.month - 1) // 3) + 1
    q_last = q_first + 2
    return {
        "monthly": (day.replace(day=1), day.replace(day=last)),
        "quarterly": (
            date(day.year, q_first, 1),
            date(day.year, q_last, calendar.monthrange(day.year, q_last)[1]),
        ),
        "annual": (date(day.year, 1, 1), date(day.year, 12, 31)),
    }


def _usable_cards(world: World, day: date) -> pl.DataFrame:
    """Cards a purchase or refund can be authorized on today, with what the limit check needs.

    Columns: account_id, card_id, budget_id, user_id, card_created_at, lower (micros: the later
    of the card's and the account's last change), spend_cents (null = no card limit),
    budget_cents, period_start, period_end. Sorted by card_id.
    """
    cards = world.table_frame("cards").filter(pl.col("status") == "active")
    accounts = (
        world.table_frame("accounts")
        .filter(pl.col("status") == "active")
        .select(account_id="id", account_updated_at="updated_at")
    )
    periods = _calendar_periods(day)

    def bound(i: int) -> pl.Expr:
        return pl.col("period").replace_strict(
            {k: v[i] for k, v in periods.items()}, default=None, return_dtype=pl.Date
        )

    budgets = (
        world.table_frame("budgets")
        .filter(~pl.col("is_archived"))
        .select(
            budget_id="id",
            budget_cents=(pl.col("amount") * 100).cast(pl.Int64),
            period_start=bound(0).fill_null(pl.col("start_date")),
            period_end=bound(1).fill_null(pl.col("end_date")),
        )
    )
    removed = (
        world.table_frame("account_user_memberships")
        .filter(pl.col("removed_at").is_not_null())
        .select("account_id", cardholder_user_id="user_id")
    )
    return (
        cards.join(accounts, on="account_id", how="inner")
        .join(budgets, on="budget_id", how="inner")
        .join(removed, on=["account_id", "cardholder_user_id"], how="anti")
        .select(
            "account_id",
            card_id="id",
            budget_id="budget_id",
            user_id="cardholder_user_id",
            card_created_at="created_at",
            lower=pl.max_horizontal(
                pl.col("updated_at").dt.epoch("us"), pl.col("account_updated_at").dt.epoch("us")
            ),
            spend_cents=(pl.col("spend_limit") * 100).cast(pl.Int64),
            budget_cents="budget_cents",
            period_start="period_start",
            period_end="period_end",
        )
        .sort("card_id")
    )


def _foreign(amount_cents: np.ndarray, usd_rate: np.ndarray, decimals: np.ndarray) -> np.ndarray:
    """Original-currency amounts in cents-of-that-currency: amount / rate rounded to the
    currency's minor units. NaN rates (US merchants) give 0, masked out by the caller."""
    valid = ~np.isnan(usd_rate)
    rate = np.where(valid, usd_rate, 1.0)
    dec = np.where(valid, decimals, 2).astype(np.int64)
    units = np.rint(amount_cents / 100 / rate * 10.0**dec) / 10.0**dec
    return np.rint(units * 100).astype(np.int64)


def _check_limits(world: World, day: date, attempts: pl.DataFrame) -> np.ndarray:
    """Which purchase attempts break a limit (ADR 0005, rules 1-6); updates `period_spend`.

    `attempts` has one row per purchase with budget_id, card_id, cents, authorized micros and
    the limits and period of its budget. Within a day, attempts are checked in authorization
    order against the approved spend before today plus every earlier attempt today, canceled or
    not, so approved spend can never exceed a limit. Returns a bool array: True = canceled.
    """
    world.period_spend = world.period_spend.filter(pl.col("period_end") >= day)
    n = attempts.height
    if n == 0:
        return np.zeros(0, dtype=bool)
    spend = world.period_spend
    prior = {
        kind: spend.filter(pl.col("kind") == kind).select(
            key=pl.col("key"), period_start="period_start", prior="cents"
        )
        for kind in ("budget", "card")
    }
    checked = (
        attempts.with_row_index("row")
        .sort("authorized", "row")
        .join(
            prior["budget"].rename({"key": "budget_id", "prior": "budget_prior"}),
            on=["budget_id", "period_start"],
            how="left",
            maintain_order="left",
        )
        .join(
            prior["card"].rename({"key": "card_id", "prior": "card_prior"}),
            on=["card_id", "period_start"],
            how="left",
            maintain_order="left",
        )
        .with_columns(
            over_budget=pl.col("budget_prior").fill_null(0)
            + pl.col("cents").cum_sum().over("budget_id")
            > pl.col("budget_cents"),
            over_card=pl.col("spend_cents").is_not_null()
            & (
                pl.col("card_prior").fill_null(0) + pl.col("cents").cum_sum().over("card_id")
                > pl.col("spend_cents")
            ),
        )
        .with_columns(canceled=pl.col("over_budget") | pl.col("over_card"))
        .sort("row")
    )
    ok = checked.filter(~pl.col("canceled"))
    added = pl.concat(
        [
            ok.group_by("budget_id", "period_start", "period_end")
            .agg(cents=pl.col("cents").sum())
            .select(
                kind=pl.lit("budget"),
                key="budget_id",
                period_start="period_start",
                period_end="period_end",
                cents="cents",
            ),
            ok.filter(pl.col("spend_cents").is_not_null())
            .group_by("card_id", "period_start", "period_end")
            .agg(cents=pl.col("cents").sum())
            .select(
                kind=pl.lit("card"),
                key="card_id",
                period_start="period_start",
                period_end="period_end",
                cents="cents",
            ),
        ]
    )
    world.period_spend = (
        pl.concat([spend, added.cast(PERIOD_SPEND_SCHEMA)])
        .group_by("kind", "key", "period_start", "period_end")
        .agg(cents=pl.col("cents").sum())
        .sort("kind", "key", "period_start")
    )
    return checked["canceled"].to_numpy()


def create(world: World, day: date, rng: np.random.Generator) -> pl.DataFrame:
    table = world.platform.table(TABLE)
    p = table.params_as(TransactionParams)

    usable = _usable_cards(world, day)
    refunds = world.pending["refunds"]
    due = refunds.filter(pl.col("due_date") <= day)
    world.pending["refunds"] = refunds.filter(pl.col("due_date") > day)

    # --- how many purchases each account makes today -----------------------------------------
    tx = world.txn_accounts
    n_acc = tx.height
    wd = np.asarray(p.weekday_factor, dtype=np.float64)
    lam = (
        tx["daily_rate"].to_numpy()
        * (wd / wd.mean())[day.weekday()]
        * p.month_factor[day.month - 1]
    )
    drawn = rng.poisson(lam) if n_acc else np.zeros(0, dtype=np.int64)
    oldest = usable.group_by("account_id").agg(oldest=pl.col("card_created_at").min())
    info = tx.select("account_id", "has_transacted").join(
        oldest, on="account_id", how="left", maintain_order="left"
    )
    eligible = info["oldest"].is_not_null().to_numpy()
    age_ok = (
        info.select(
            ok=(pl.lit(day) - pl.col("oldest").dt.date()).dt.total_days()
            >= p.first_purchase_within_days
        )["ok"]
        .fill_null(False)
        .to_numpy()
    )
    forced = eligible & ~tx["has_transacted"].to_numpy() & age_ok
    counts = np.where(eligible, drawn, 0) + forced
    n_pur = int(counts.sum())

    # --- purchases ---------------------------------------------------------------------------
    u_card, u_time, u_merchant, z = (
        rng.random(n_pur),
        rng.random(n_pur),
        rng.random(n_pur),
        rng.standard_normal(n_pur),
    )
    account_ids = np.repeat(tx["account_id"].to_numpy(), counts).astype("U36")
    cands = usable.with_columns(w=pl.lit(1.0))
    card = children.pick_one(account_ids, u_card, cands)
    merchants = spend.merchant_catalogue(world)
    cdf = np.cumsum(spend.merchant_weights(merchants.height, p.merchant_zipf_s))
    pick = np.minimum(np.searchsorted(cdf, u_merchant), merchants.height - 1)
    amount_spec = table.column("amount").distribution
    picked = merchants[pick]
    median = picked["median"].to_numpy()
    cents = to_cents(
        np.clip(np.exp(np.log(median) + amount_spec.sigma * z), amount_spec.min, amount_spec.max)
    )
    purchases = pl.DataFrame(
        {
            "account_id": account_ids,
            "card_id": card["card_id"],
            "budget_id": card["budget_id"],
            "user_id": card["user_id"],
            "merchant_id": picked["merchant_id"],
            "merchant_name": picked["merchant_name"],
            "mcc": picked["mcc"],
            "original_transaction_id": pl.Series([None] * n_pur, dtype=pl.String),
            "type": np.full(n_pur, "purchase"),
            "cents": cents,
            "original_currency": picked["original_currency"],
            "usd_rate": picked["usd_rate"].fill_null(float("nan")),
            "decimals": picked["decimals"].fill_null(2),
            "lower": card["lower"],
            "card_limit": card["spend_cents"],
            "budget_limit": card["budget_cents"],
            "period_start": card["period_start"],
            "period_end": card["period_end"],
            "u_time": u_time,
        },
        schema_overrides={"original_currency": pl.String},
    )
    purchases = purchases.with_columns(
        original_cents=pl.Series(
            _foreign(cents, purchases["usd_rate"].to_numpy(), purchases["decimals"].to_numpy())
        )
    ).drop("usd_rate", "decimals")

    # --- refunds that are due and still usable -----------------------------------------------
    r = due.join(
        usable.select("card_id", "lower", "card_created_at"), on="card_id", how="inner"
    ).sort("original_transaction_id")
    n_ref = r.height
    u_ref = rng.random(n_ref)
    refunds_df = pl.DataFrame(
        {
            "account_id": r["account_id"],
            "card_id": r["card_id"],
            "budget_id": r["budget_id"],
            "user_id": r["user_id"],
            "merchant_id": r["merchant_id"],
            "merchant_name": r["merchant_name"],
            "mcc": r["mcc"],
            "original_transaction_id": r["original_transaction_id"],
            "type": np.full(n_ref, "refund"),
            "cents": -r["amount_cents"],
            "original_currency": r["original_currency"],
            "lower": r["lower"],
            "u_time": u_ref,
            "original_cents": -r["original_cents"],
        },
        schema_overrides={"original_currency": pl.String},
    )

    # --- limits, then assemble ---------------------------------------------------------------
    micros = children.creation_micros(day, purchases["lower"].to_numpy(), u_time)
    attempts = purchases.with_columns(authorized=pl.Series(micros))
    over = _check_limits(
        world,
        day,
        attempts.select(
            "budget_id",
            "card_id",
            "cents",
            "authorized",
            spend_cents="card_limit",
            budget_cents="budget_limit",
            period_start="period_start",
            period_end="period_end",
        ),
    )
    purchases = purchases.with_columns(
        authorized=pl.Series(micros), over=pl.Series(over, dtype=pl.Boolean)
    )
    refund_micros = children.creation_micros(day, refunds_df["lower"].to_numpy(), u_ref)
    refunds_df = refunds_df.with_columns(
        authorized=pl.Series(refund_micros), over=pl.Series([False] * n_ref, dtype=pl.Boolean)
    )
    rows = pl.concat(
        [
            purchases.select(refunds_df.columns),
            refunds_df,
        ]
    )
    total = rows.height
    if total == 0:
        return empty_frame(table)
    when = timestamps_from_micros(rows["authorized"].to_numpy())
    foreign = rows["original_currency"].is_not_null().to_numpy()
    original = cents_to_decimal(rows["original_cents"].fill_null(0).to_numpy()).set(
        pl.Series(~foreign), None
    )
    ids = uuid4_strings(rng, total)
    df = pl.DataFrame(
        {
            "id": ids,
            "account_id": rows["account_id"],
            "card_id": rows["card_id"],
            "budget_id": rows["budget_id"],
            "user_id": rows["user_id"],
            "merchant_id": rows["merchant_id"],
            "merchant_name": rows["merchant_name"],
            "mcc": rows["mcc"],
            "original_transaction_id": rows["original_transaction_id"],
            "type": rows["type"],
            "amount": cents_to_decimal(rows["cents"].to_numpy()),
            "currency": np.full(total, "USD"),
            "original_amount": original,
            "original_currency": rows["original_currency"],
            "authorized_at": when,
            "cleared_at": pl.Series([None] * total, dtype=UTC_US),
            "transaction_date": when.dt.date(),
            "status": np.full(total, "pending"),
            "updated_at": when,
        }
    )

    # --- queue settlement; remember which accounts now have a transaction ---------------------
    canceled = rows["over"].to_numpy()
    u_days = rng.random(total)
    clear = p.clear_days
    cancel = p.cancel_days
    clear_days = (clear.min + np.floor(u_days * (clear.max - clear.min + 1))).astype(np.int64)
    cancel_days = (cancel.min + np.floor(u_days * (cancel.max - cancel.min + 1))).astype(np.int64)
    delay = np.where(canceled, cancel_days, clear_days)
    queued = pl.DataFrame(
        {
            "transaction_id": ids,
            "due_date": dates_from_epoch_days(epoch_days(day) + delay),
            "outcome": np.where(canceled, "canceled", "cleared"),
        },
        schema=RESOLUTIONS_SCHEMA,
    )
    world.txn_resolutions = pl.concat([world.txn_resolutions, queued])
    world.txn_accounts = world.txn_accounts.with_columns(
        has_transacted=pl.col("has_transacted")
        | pl.col("account_id").is_in(pl.Series(account_ids).implode())
    )
    return conform(df, table)


def advance(world: World, day: date, rng: np.random.Generator) -> pl.DataFrame:
    """Settle the pending transactions that are due: cleared (`cleared_at = updated_at`) or
    canceled, at a random time today. A cleared purchase may queue its refund. Settlement is not
    new activity: it ignores what has happened to the card or account since authorization."""
    table = world.platform.table(TABLE)
    p = table.params_as(TransactionParams)
    queue = world.txn_resolutions
    due = queue.filter(pl.col("due_date") <= day)  # `<=`: a skipped day is not lost
    world.txn_resolutions = queue.filter(pl.col("due_date") > day)
    if due.height == 0:
        return empty_frame(table)
    rows = (
        world.table_frame(TABLE)
        .join(due.select(id="transaction_id", outcome="outcome"), on="id", how="inner")
        .sort("id")
    )
    n = rows.height
    offset = rng.integers(0, MICROS_PER_DAY, n)
    u_refund = rng.random(n)
    delay = rng.integers(int(p.refund_delay_days.min), int(p.refund_delay_days.max) + 1, n)
    at = timestamps_from_micros(epoch_days(day) * MICROS_PER_DAY + offset)
    cleared = (rows["outcome"] == "cleared").to_numpy()
    out = rows.with_columns(
        status=pl.col("outcome"),
        cleared_at=pl.when(pl.Series(cleared)).then(at).otherwise(None),
        updated_at=at,
    ).drop("outcome")

    refund = cleared & (rows["type"] == "purchase").to_numpy() & (u_refund < p.refund_share)
    if refund.any():
        r = rows.filter(pl.Series(refund))
        queued = pl.DataFrame(
            {
                "original_transaction_id": r["id"],
                "account_id": r["account_id"],
                "card_id": r["card_id"],
                "budget_id": r["budget_id"],
                "user_id": r["user_id"],
                "merchant_id": r["merchant_id"],
                "merchant_name": r["merchant_name"],
                "mcc": r["mcc"],
                "amount_cents": (r["amount"] * 100).cast(pl.Int64),
                "original_cents": (r["original_amount"] * 100).cast(pl.Int64),
                "original_currency": r["original_currency"],
                "due_date": dates_from_epoch_days(epoch_days(day) + delay[refund]),
            },
            schema=world.pending["refunds"].schema,
        )
        world.pending["refunds"] = pl.concat([world.pending["refunds"], queued])
    return out
