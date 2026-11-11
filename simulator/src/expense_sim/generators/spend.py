"""Account spend profiles: purchase intensity, merchant mix and expected spend (ADR 0006).

An account's purchase intensity is drawn once, when `accounts.create` creates the account, and
kept in `world.txn_accounts` (generator state). `transactions.create` draws purchases from it, and
`accounts.create` sizes the credit limit from the expected monthly spend it implies, so limits
follow how much each account buys.

The merchant catalogue lives here too: the expected purchase amount and the daily purchases use
the same popularity order and category medians.
"""

from __future__ import annotations

import numpy as np
import polars as pl

from expense_sim.config import TransactionParams
from expense_sim.pools import KNOWN_MERCHANTS
from expense_sim.rng import sample_numeric
from expense_sim.world import World

DAYS_PER_MONTH = 365.25 / 12  # the spec's purchase rate is per month


def _params(world: World) -> TransactionParams:
    return world.platform.table("transactions").params_as(TransactionParams)


def merchant_catalogue(world: World) -> pl.DataFrame:
    """Merchants in popularity order (rank 0 first): the well-known ones, then the long tail,
    each group in a seeded shuffle that does not depend on the day. Adds the median purchase
    amount and the foreign-currency columns (null for US merchants)."""
    p = _params(world)
    m = world.table_frame("merchants")
    n_known = min(len(KNOWN_MERCHANTS), m.height)
    shuffle = world.rng.for_key("merchant_rank")
    order = np.concatenate(
        [shuffle.permutation(n_known), n_known + shuffle.permutation(m.height - n_known)]
    )
    ranked = m[order]
    rates = {c: v.usd_rate for c, v in p.currencies.items()}
    decimals = {c: v.decimals for c, v in p.currencies.items()}
    currency = pl.col("country").replace_strict(p.country_currency, return_dtype=pl.String)
    return ranked.select(
        merchant_id="id",
        merchant_name="name",
        mcc="mcc",
        median=pl.col("category").replace_strict(p.category_median_amount, return_dtype=pl.Float64),
        original_currency=pl.when(currency == "USD").then(None).otherwise(currency),
        usd_rate=currency.replace_strict(rates, default=None, return_dtype=pl.Float64),
        decimals=currency.replace_strict(decimals, default=None, return_dtype=pl.Int64),
    )


def merchant_weights(n: int, zipf_s: float) -> np.ndarray:
    """Zipf popularity of merchant ranks 1..n, normalized to sum to 1."""
    w = np.arange(1, n + 1, dtype=np.float64) ** -zipf_s
    return w / w.sum()


def expected_purchase_usd(world: World) -> float:
    """Mean purchase amount implied by the spec: the popularity-weighted category medians times
    the lognormal mean factor exp(sigma^2 / 2). Ignores the amount's min/max clipping."""
    p = _params(world)
    sigma = world.platform.table("transactions").column("amount").distribution.sigma
    median = merchant_catalogue(world)["median"].to_numpy()
    if len(median) == 0:  # no merchants (hand-built test worlds): no expected spend
        return 0.0
    w = merchant_weights(len(median), p.merchant_zipf_s)
    return float((w * median).sum() * np.exp(sigma**2 / 2))


def register(
    world: World, rng: np.random.Generator, account_ids: np.ndarray, entity_ids: np.ndarray
) -> np.ndarray:
    """Draw the purchase intensity of new accounts, keep it in `world.txn_accounts`, and return
    each account's expected monthly spend in USD."""
    n = len(account_ids)
    if n == 0:
        return np.zeros(0)
    table = world.platform.table("transactions")
    p = _params(world)
    entities = world.table_frame("business_entities").select(
        "employee_count_band", "industry_naics", business_entity_id="id"
    )
    joined = pl.DataFrame(
        {"business_entity_id": entity_ids}, schema={"business_entity_id": pl.String}
    ).join(entities, on="business_entity_id", how="left", maintain_order="left")
    intensity = sample_numeric(rng, table.volume.rate.distribution, n)
    band = joined["employee_count_band"].replace_strict(p.band_factor, return_dtype=pl.Float64)
    industry = joined["industry_naics"].replace_strict(p.industry_factor, return_dtype=pl.Float64)
    # An entity missing from the world (hand-built tests) gets no expected spend: the limits
    # fall back to their floors.
    monthly = np.nan_to_num(intensity * band.to_numpy() * industry.to_numpy())
    expected = monthly * expected_purchase_usd(world)
    added = pl.DataFrame(
        {
            "account_id": account_ids,
            "intensity": intensity,
            "daily_rate": monthly / DAYS_PER_MONTH,
            "expected_monthly_usd": expected,
            "has_transacted": np.zeros(n, dtype=bool),
        },
        schema=world.txn_accounts.schema,
    )
    world.txn_accounts = pl.concat([world.txn_accounts, added])
    return expected


def expected_monthly_cents(world: World, account_ids: np.ndarray) -> np.ndarray:
    """Expected monthly spend of each account, in cents (0 if unknown)."""
    items = pl.DataFrame({"account_id": account_ids}, schema={"account_id": pl.String})
    joined = items.join(
        world.txn_accounts.select("account_id", "expected_monthly_usd"),
        on="account_id",
        how="left",
        maintain_order="left",
    )
    return np.rint(joined["expected_monthly_usd"].fill_null(0.0).to_numpy() * 100)
