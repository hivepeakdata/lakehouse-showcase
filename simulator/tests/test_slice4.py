"""Slice 4 tests: transactions, limit enforcement (ADR 0005), settlement and refunds.

Invariants covered (docs/simulator-design.md): 1-3, 4, 5 (transactions part), 8, 9, 11. Shares and
rates use a scale-0.05 run to 2023-12-31; the rest use the shared scale-0.01 run.
"""

from __future__ import annotations

import threading
from datetime import date, timedelta

import numpy as np
import polars as pl
import pytest

from expense_sim.generators import ADVANCERS, CREATORS, EVICTIONS, transactions
from expense_sim.pools import KNOWN_MERCHANTS
from expense_sim.world import World
from tests import conftest
from tests.conftest import PLATFORM, SEED, cached_run
from tests.invariants import assert_primary_keys_valid, assert_update_timestamps

AS_OF = conftest.AS_OF


@pytest.fixture(scope="module")
def calib(request):
    return cached_run(request.config.cache, as_of=date(2023, 12, 31), scale=0.05)


def _versions(run, table: str) -> pl.DataFrame:
    return run.read(table).sort("updated_at")


def _asof(rows: pl.DataFrame, run, table: str, key: str, **cols: str) -> pl.DataFrame:
    """Columns of the version of `table` (keyed by `id`) that was current at `authorized_at`."""
    right = _versions(run, table).select(
        pl.col("id").alias(key),
        pl.col("updated_at").alias("_v"),
        **{n: pl.col(c) for n, c in cols.items()},
    )
    return (
        rows.sort("authorized_at")
        .join_asof(right, left_on="authorized_at", right_on="_v", by=key, check_sortedness=False)
        .drop("_v")
    )


# --- registration and spec ---------------------------------------------------------------------


def test_transactions_registered_and_evicted():
    assert "transactions" in CREATORS and "transactions" in ADVANCERS
    assert "transactions" in EVICTIONS


def test_pool_countries_have_currencies(run):
    p = run.spec.platforms[PLATFORM].table("transactions").params
    countries = set(run.final_state("merchants")["country"])
    assert countries <= set(p.country_currency)


def test_world_evict_and_stop_after(tmp_path):
    run = conftest.do_run(tmp_path, as_of=date(2020, 1, 20), stop_after="accounts")
    assert "transactions" in run.summary.skipped_tables and "users" in run.summary.skipped_tables
    spec = run.spec
    w = World.create(spec, PLATFORM, date(2020, 1, 1), date(2020, 1, 2), 0.01, SEED)
    w.insert("merchants", pl.DataFrame(schema=w.table_frame("merchants").schema))
    w.evict("merchants", pl.col("name") == "x")  # nothing there: must not fail


# --- invariants 1-3 ----------------------------------------------------------------------------


def test_inv1_primary_keys(run):
    assert_primary_keys_valid(run.read("transactions"), "id")


def test_inv2_foreign_keys_resolve(run):
    t = run.final_state("transactions")
    for col, parent in [
        ("account_id", "accounts"),
        ("card_id", "cards"),
        ("budget_id", "budgets"),
        ("user_id", "users"),
        ("merchant_id", "merchants"),
    ]:
        assert set(t[col]) <= set(run.final_state(parent)["id"]), col
    refunds = t.filter(pl.col("type") == "refund")
    assert set(refunds["original_transaction_id"]) <= set(t["id"])


def test_inv3_ids_agree_with_the_card(run):
    t = run.final_state("transactions")
    cards = run.final_state("cards").select(
        card_id="id", c_account="account_id", c_budget="budget_id", c_user="cardholder_user_id"
    )
    j = t.join(cards, on="card_id")
    assert j.height == t.height
    assert (j["account_id"] == j["c_account"]).all()
    assert (j["budget_id"] == j["c_budget"]).all()
    assert (j["user_id"] == j["c_user"]).all()
    budgets = run.final_state("budgets").select(budget_id="id", b_account="account_id")
    assert (
        t.join(budgets, on="budget_id")["account_id"]
        == t.join(budgets, on="budget_id")["b_account"]
    ).all()


def test_merchant_columns_are_copied(run):
    t = run.final_state("transactions")
    m = run.final_state("merchants").select(merchant_id="id", n="name", c="mcc")
    j = t.join(m, on="merchant_id")
    assert (j["merchant_name"] == j["n"]).all() and (j["mcc"] == j["c"]).all()


# --- invariant 4 and settlement (11) -----------------------------------------------------------


def test_inv4_nothing_pending_older_than_7_days(run):
    t = run.final_state("transactions").filter(pl.col("status") == "pending")
    assert t.height > 0
    assert ((AS_OF - t["transaction_date"]).dt.total_days() <= 7).all()


def test_inv11_updates_and_settlement_timing(run):
    raw = run.read("transactions")
    assert_update_timestamps(raw, "id", status_col=None)
    ins = raw.filter(pl.col("_op") == "insert")
    assert (ins["status"] == "pending").all() and ins["cleared_at"].is_null().all()
    assert raw.group_by("id").len()["len"].max() == 2
    upd = (
        raw.filter(pl.col("_op") == "update")
        .join(ins.select("id", auth="authorized_at"), on="id")
        .with_columns(
            days=(pl.col("updated_at").dt.date() - pl.col("auth").dt.date()).dt.total_days()
        )
    )
    cleared = upd.filter(pl.col("status") == "cleared")
    canceled = upd.filter(pl.col("status") == "canceled")
    assert canceled.height > 0
    assert cleared["days"].min() >= 1 and cleared["days"].max() <= 3
    assert canceled["days"].min() >= 1 and canceled["days"].max() <= 2
    assert (cleared["cleared_at"] == cleared["updated_at"]).all()
    assert canceled["cleared_at"].is_null().all()
    assert (canceled["type"] == "purchase").all()


# --- invariant 5: authorization only while everything is usable --------------------------------


def test_inv5_authorized_only_while_usable(run):
    t = run.final_state("transactions")
    t = _asof(t, run, "accounts", "account_id", a_status="status")
    t = _asof(t, run, "cards", "card_id", c_status="status", c_created="created_at")
    t = _asof(t, run, "budgets", "budget_id", b_archived="is_archived")
    assert (t["a_status"] == "active").all()
    assert (t["c_status"] == "active").all()
    assert (t["authorized_at"] > t["c_created"]).all()
    assert (~t["b_archived"]).all()
    # never on a day the account closed or the card ended
    cards = run.final_state("cards").select(card_id="id", canceled_at="canceled_at")
    j = t.join(cards, on="card_id").filter(pl.col("canceled_at").is_not_null())
    assert (j["authorized_at"].dt.date() < j["canceled_at"].dt.date()).all()
    acc = run.final_state("accounts").select(account_id="id", closed_at="closed_at")
    j = t.join(acc, on="account_id").filter(pl.col("closed_at").is_not_null())
    assert (j["authorized_at"].dt.date() < j["closed_at"].dt.date()).all()
    m = (
        run.final_state("account_user_memberships")
        .select("account_id", user_id="user_id", removed_at="removed_at")
        .filter(pl.col("removed_at").is_not_null())
    )
    j = t.join(m, on=["account_id", "user_id"])
    assert (j["authorized_at"].dt.date() < j["removed_at"].dt.date()).all()


# --- invariant 8: limits -----------------------------------------------------------------------


def _period_keys(t: pl.DataFrame, budgets: pl.DataFrame) -> pl.DataFrame:
    """Attach the budget's period start (independent of the generator's code)."""
    d = pl.col("transaction_date")
    start = (
        pl.when(pl.col("period") == "monthly")
        .then(d.dt.truncate("1mo"))
        .when(pl.col("period") == "quarterly")
        .then(pl.date(d.dt.year(), ((d.dt.month() - 1) // 3) * 3 + 1, 1))
        .when(pl.col("period") == "annual")
        .then(pl.date(d.dt.year(), 1, 1))
        .otherwise(pl.col("start_date"))
    )
    return t.join(
        budgets.select(
            budget_id="id",
            period="period",
            start_date="start_date",
            b_limit=(pl.col("amount") * 100).cast(pl.Int64),
        ),
        on="budget_id",
    ).with_columns(period_start=start, cents=(pl.col("amount") * 100).cast(pl.Int64))


def _breaches(run) -> pl.DataFrame:
    """Per purchase: would it break a limit, by recomputing ADR 0005 from the emitted rows."""
    t = run.final_state("transactions").filter(pl.col("type") == "purchase")
    t = _period_keys(t, run.final_state("budgets"))
    cards = run.final_state("cards").select(
        card_id="id", c_limit=(pl.col("spend_limit") * 100).cast(pl.Int64)
    )
    t = (
        t.join(cards, on="card_id")
        .sort("authorized_at")
        .with_columns(
            approved=pl.when(pl.col("status") == "canceled").then(0).otherwise(pl.col("cents")),
            day=pl.col("transaction_date"),
        )
    )
    out = t
    for key, limit, name in [("budget_id", "b_limit", "b"), ("card_id", "c_limit", "c")]:
        g = [key, "period_start"]
        daily = (
            t.group_by(*g, "day")
            .agg(a=pl.col("approved").sum())
            .sort(*g, "day")
            .with_columns(before=pl.col("a").cum_sum().over(g) - pl.col("a"))
        )
        out = out.join(
            daily.select(*g, "day", pl.col("before").alias(f"{name}_before")), on=[*g, "day"]
        )
        out = out.with_columns(
            **{f"{name}_cum": pl.col("cents").cum_sum().over([*g, "day"])}
        ).with_columns(
            **{
                f"{name}_over": (
                    pl.col(f"{name}_before") + pl.col(f"{name}_cum") > pl.col(limit)
                ).fill_null(False)
            }
        )
    # Pending rows (the last days) have no outcome yet: only fully settled days count.
    out = out.filter(pl.col("day") <= AS_OF - timedelta(days=8))
    return out.with_columns(
        breach=pl.col("b_over") | (pl.col("c_limit").is_not_null() & pl.col("c_over"))
    )


def test_inv8_canceled_iff_a_limit_was_broken(run):
    b = _breaches(run)
    assert b.height > 0
    canceled = (b["status"] == "canceled").to_numpy()
    assert canceled.any() and (~canceled).any()
    assert (canceled == b["breach"].to_numpy()).all()


def test_inv8_approved_spend_within_limits(run):
    b = _breaches(run).filter(pl.col("status") != "canceled")
    per_budget = b.group_by("budget_id", "period_start").agg(
        s=pl.col("cents").sum(), lim=pl.col("b_limit").first()
    )
    assert (per_budget["s"] <= per_budget["lim"]).all()
    per_card = (
        b.filter(pl.col("c_limit").is_not_null())
        .group_by("card_id", "period_start")
        .agg(s=pl.col("cents").sum(), lim=pl.col("c_limit").first())
    )
    assert per_card.height > 0 and (per_card["s"] <= per_card["lim"]).all()


def test_check_limits_on_a_hand_built_day(tmp_path):
    """Two budgets, two cards; attempts that cross each limit (ADR 0005, rule 5)."""
    w = World.create(conftest.load_spec(), PLATFORM, date(2020, 1, 1), date(2020, 2, 1), 0.01, SEED)
    day = date(2020, 1, 15)
    p0, p1 = date(2020, 1, 1), date(2020, 1, 31)
    # budget A: 1000.00; card a1 limited to 600.00. budget B: 500.00; card b1 unlimited.
    # (budget, card, cents, time): the 3rd A attempt crosses the card limit; the 2nd B crosses B.
    rows = [
        ("A", "a1", 30_000, 1),
        ("A", "a1", 25_000, 2),
        ("A", "a1", 10_000, 3),  # card: 55k, 65k>60k
        ("B", "b1", 20_000, 4),
        ("B", "b1", 40_000, 5),
        ("B", "b1", 1_000, 6),  # B: 20k, 60k>50k, 61k>50k
    ]
    attempts = pl.DataFrame(
        {
            "budget_id": [r[0] for r in rows],
            "card_id": [r[1] for r in rows],
            "cents": [r[2] for r in rows],
            "authorized": [r[3] for r in rows],
            "spend_cents": [60_000] * 3 + [None] * 3,
            "budget_cents": [100_000] * 3 + [50_000] * 3,
            "period_start": [p0] * 6,
            "period_end": [p1] * 6,
        },
        schema_overrides={"spend_cents": pl.Int64},
    )
    over = transactions._check_limits(w, day, attempts)
    assert over.tolist() == [False, False, True, False, True, True]
    spend = {(r["kind"], r["key"]): r["cents"] for r in w.period_spend.to_dicts()}
    assert spend == {("budget", "A"): 55_000, ("card", "a1"): 55_000, ("budget", "B"): 20_000}
    # next day starts from approved spend only: a 50.00 purchase on A fits (55k+5k = 60k)
    nxt = attempts.head(1).with_columns(cents=pl.lit(5_000, dtype=pl.Int64))
    assert transactions._check_limits(w, date(2020, 1, 16), nxt).tolist() == [False]
    # and ended periods are pruned
    transactions._check_limits(
        w,
        date(2020, 2, 3),
        nxt.with_columns(
            period_start=pl.lit(date(2020, 2, 1)), period_end=pl.lit(date(2020, 2, 29))
        ),
    )
    assert (w.period_spend["period_end"] >= date(2020, 2, 3)).all()


# --- refunds -----------------------------------------------------------------------------------


def test_refunds_mirror_their_purchase(run):
    t = run.final_state("transactions")
    r = t.filter(pl.col("type") == "refund")
    assert r.height > 0
    assert (r["status"] != "canceled").all()
    assert t.filter(pl.col("type") == "purchase")["original_transaction_id"].is_null().all()
    p = t.filter(pl.col("type") == "purchase").select(
        original_transaction_id="id",
        p_amount="amount",
        p_card="card_id",
        p_user="user_id",
        p_budget="budget_id",
        p_merchant="merchant_id",
        p_status="status",
        p_cleared="cleared_at",
    )
    j = r.join(p, on="original_transaction_id")
    assert j.height == r.height
    assert (j["amount"] == -j["p_amount"]).all()
    assert (j["card_id"] == j["p_card"]).all() and (j["user_id"] == j["p_user"]).all()
    assert (j["budget_id"] == j["p_budget"]).all() and (j["merchant_id"] == j["p_merchant"]).all()
    assert (j["p_status"] == "cleared").all()
    delay = (j["transaction_date"] - j["p_cleared"].dt.date()).dt.total_days()
    assert delay.min() >= 1 and delay.max() <= 30
    assert j["original_transaction_id"].n_unique() == j.height  # one refund per purchase


# --- inv 9 -------------------------------------------------------------------------------------


def test_inv9_active_accounts_with_an_old_card_have_a_transaction(run):
    cards = run.final_state("cards").filter(
        (pl.col("status") == "active")
        & (pl.col("created_at").dt.date() <= AS_OF - pl.duration(days=30))
    )
    accounts = run.final_state("accounts").filter(pl.col("status") == "active")
    must = set(accounts["id"]) & set(cards["account_id"])
    assert len(must) > 20
    assert must <= set(run.final_state("transactions")["account_id"])


# --- money, FX ---------------------------------------------------------------------------------


def test_foreign_amounts(run):
    t = run.final_state("transactions")
    p = run.spec.platforms[PLATFORM].table("transactions").params
    m = run.final_state("merchants").select(merchant_id="id", country="country")
    j = t.join(m, on="merchant_id")
    foreign = j.filter(pl.col("country") != "US")
    assert foreign.height > 0
    assert foreign["original_amount"].is_not_null().all()
    assert j.filter(pl.col("country") == "US")["original_amount"].is_null().all()
    assert j.filter(pl.col("country") == "US")["original_currency"].is_null().all()
    assert (t["currency"] == "USD").all()
    for cur, spec in p.currencies.items():
        f = foreign.filter(pl.col("original_currency") == cur)
        if f.height == 0:
            continue
        back = f["original_amount"].cast(pl.Float64) * spec.usd_rate
        tol = 0.5 * 10 ** (-spec.decimals) * spec.usd_rate + 0.006
        assert ((back - f["amount"].cast(pl.Float64)).abs() <= tol).all(), cur
        if spec.decimals == 0:
            assert (
                f["original_amount"].cast(pl.Int64).cast(pl.Decimal(18, 2)) == f["original_amount"]
            ).all()


# --- rates and shares (calibration run) --------------------------------------------------------


def test_weekend_volume_is_a_third_of_weekdays(calib):
    t = calib.final_state("transactions").filter(pl.col("type") == "purchase")
    by = t.group_by(pl.col("transaction_date").dt.weekday().alias("wd")).len()
    perday = dict(zip(by["wd"], by["len"], strict=True))
    weekday = np.mean([perday[i] for i in range(1, 6)])
    weekend = np.mean([perday[6], perday[7]])
    assert 0.25 <= weekend / weekday <= 0.35


def test_merchant_popularity_is_zipf(calib):
    t = calib.final_state("transactions").filter(pl.col("type") == "purchase")
    top = t.group_by("merchant_id").len().sort("len", descending=True).head(50)
    assert 0.33 <= top["len"].sum() / t.height <= 0.43
    known = {k[0] for k in KNOWN_MERCHANTS}
    names = set(
        t.group_by("merchant_name").len().sort("len", descending=True).head(40)["merchant_name"]
    )
    assert len(names & known) > 20  # the well-known merchants rank first


def test_purchase_amount_median(calib):
    t = calib.final_state("transactions").filter(pl.col("type") == "purchase")
    med = t["amount"].cast(pl.Float64).median()
    assert 38 <= med <= 55  # the spec's reference median is 45
    assert t["amount"].cast(pl.Float64).min() >= 0.5


def test_type_mix_follows_refund_share(calib):
    t = calib.final_state("transactions")
    share = (t["type"] == "refund").mean()
    cleared = t.filter((pl.col("type") == "purchase") & (pl.col("status") == "cleared")).height
    # refunds are 3% of cleared purchases, some dropped when the card is no longer usable
    assert 0.012 * (cleared / t.height) < share <= 0.03 * (cleared / t.height) * 1.1


def test_limits_follow_purchase_volume(calib):
    """ADR 0006: credit_limit is sized from the account's expected spend, so it tracks the spend
    the account actually makes (attempted purchases, canceled or not)."""
    p = calib.spec.platforms[conftest.PLATFORM].table("accounts").params
    tx = calib.inserts("transactions").filter(pl.col("type") == "purchase")
    per = (
        tx.group_by("account_id")
        .agg(
            n=pl.len(),
            usd=pl.col("amount").cast(pl.Float64).sum(),
            days=(pl.col("authorized_at").max() - pl.col("authorized_at").min()).dt.total_days()
            + 1,
        )
        .filter(pl.col("n") >= 100)
        .with_columns(monthly=pl.col("usd") / pl.col("days") * 30.44)
        .join(
            calib.inserts("accounts").select(
                account_id="id", credit=pl.col("credit_limit").cast(pl.Float64)
            ),
            on="account_id",
        )
    )
    assert per.height > 50
    corr = np.corrcoef(np.log(per["monthly"].to_numpy()), np.log(per["credit"].to_numpy()))[0, 1]
    assert corr > 0.7  # independent draws (before ADR 0006) gave ~0.4
    ratio = (per["credit"] / per["monthly"]).median() / p.credit_headroom.median
    assert 0.6 < ratio < 2.0  # realized spend runs a bit under expected (cards not always usable)


def test_canceled_share_is_an_outcome_of_limits(calib):
    """The spec's status target is an outcome of the limits, calibrated at this scale (see docs);
    every cancel is a limit breach (inv 8 test). Most cancels come from a few high-volume
    accounts, so the share is noisy: allow +-40% of the target."""
    spec = calib.spec.platforms[conftest.PLATFORM].table("transactions")
    target = spec.column("status").distribution["canceled"]
    t = calib.final_state("transactions")
    share = (t["status"] == "canceled").mean()
    assert 0.6 * target <= share <= 1.4 * target


# --- run cache across workers ------------------------------------------------------------------


class _Cache:
    def __init__(self, path):
        self.path = path

    def mkdir(self, name):
        p = self.path / name
        p.mkdir(parents=True, exist_ok=True)
        return p


def test_two_workers_build_a_cached_run_once(tmp_path, monkeypatch):
    calls = []
    real = conftest.do_run

    def counting(*a, **k):
        calls.append(1)
        return real(*a, **k)

    monkeypatch.setattr(conftest, "do_run", counting)
    cache = _Cache(tmp_path)
    results = []

    def work():
        results.append(
            cached_run(cache, as_of=date(2020, 1, 20), stop_after="accounts", name="once")
        )

    threads = [threading.Thread(target=work) for _ in range(2)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    assert len(results) == 2 and len(calls) == 1
    assert results[0].truth == results[1].truth
