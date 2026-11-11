"""In-memory simulation state.

Each table has one *current-state* frame holding the latest version of every row. `insert`
appends new rows; `update` swaps in new versions of existing keys. History is not kept in
memory (the emitted parquet files are the history), so memory is one copy of the data and
`table_frame` is O(1). `advance` functions read the current state through `table_frame`, and
`save`/`load` write these frames as they are (ADR 0007). Row order is not meaningful: an
updated row moves to the end.

Besides the tables, the world carries small cross-day state: a counter for unique tax ids, the
queues of accounts, budgets, cards and refunds that will be created later, the suspended
accounts that will reactivate and the frozen cards that will thaw.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field, fields
from datetime import date
from pathlib import Path

import polars as pl

from expense_sim.config import Platform, Spec
from expense_sim.emit import table_schema
from expense_sim.pools import NamePools, build_name_pools
from expense_sim.rng import RunRng
from expense_sim.volumes import target_rows

PENDING_SCHEMA = {
    "business_entity_id": pl.String,
    "base_name": pl.String,
    "ordinal": pl.Int64,  # 1 = second account, 2 = third, ...
    "due_date": pl.Date,
}


# Budgets and cards queued for later: one row per item still to be created for an account.
CHILD_PENDING_SCHEMA = {"account_id": pl.String, "due_date": pl.Date}
RETURNS_SCHEMA = {"account_id": pl.String, "return_date": pl.Date}
UNFREEZES_SCHEMA = {"card_id": pl.String, "return_date": pl.Date}
HOMES_SCHEMA = {"user_id": pl.String, "account_id": pl.String}
# Purchase intensity per account (spend.py, ADR 0006). `daily_rate` = intensity x band x
# industry factor, per day; `expected_monthly_usd` sizes the account's limits; `has_transacted`
# drives the forced first purchase.
TXN_ACCOUNTS_SCHEMA = {
    "account_id": pl.String,
    "intensity": pl.Float64,
    "daily_rate": pl.Float64,
    "expected_monthly_usd": pl.Float64,
    "has_transacted": pl.Boolean,
}
# Approved spend in cents, per budget or card ("kind") and calendar period (ADR 0005).
PERIOD_SPEND_SCHEMA = {
    "kind": pl.String,
    "key": pl.String,
    "period_start": pl.Date,
    "period_end": pl.Date,
    "cents": pl.Int64,
}
# How each pending transaction will settle, and when.
RESOLUTIONS_SCHEMA = {"transaction_id": pl.String, "due_date": pl.Date, "outcome": pl.String}
# Cleared purchases waiting to be refunded: what the refund copies, and when it is due.
REFUNDS_SCHEMA = {
    "original_transaction_id": pl.String,
    "account_id": pl.String,
    "card_id": pl.String,
    "budget_id": pl.String,
    "user_id": pl.String,
    "merchant_id": pl.String,
    "merchant_name": pl.String,
    "mcc": pl.String,
    "amount_cents": pl.Int64,
    "original_cents": pl.Int64,
    "original_currency": pl.String,
    "due_date": pl.Date,
}


# Snapshot contents (ADR 0007). The single place to edit when a cross-day frame is added: add it
# to SAVED_FRAMES (frames kept in a dict field go under their own key) and bump FORMAT_VERSION.
FORMAT_VERSION = 2
SAVED_FRAMES = (
    "suspension_returns",
    "card_unfreezes",
    "txn_accounts",
    "period_spend",
    "txn_resolutions",
)
SAVED_SCALARS = ("next_entity_index",)
SAVED_DICT_FRAMES = (
    "pending",
    "_current",
    "held_rows",
)  # dict[str, DataFrame] fields, one file per key
# Fields rebuilt from the manifest on load, and per-day scratch reset by the loop.
REBUILT_FIELDS = ("spec", "platform_name", "platform", "start_date", "scale", "rng", "pools")
SCRATCH_FIELDS = ("emitted", "new_user_homes", "card_reissues")


@dataclass
class TableChanges:
    """One table's rows for the current day: full new rows (`inserted`) and full new versions
    of existing rows (`updated`). A key is in at most one of them (ADR 0003, rule 3)."""

    inserted: pl.DataFrame
    updated: pl.DataFrame


@dataclass
class World:
    spec: Spec
    platform_name: str
    platform: Platform
    start_date: date
    scale: float
    rng: RunRng
    pools: NamePools

    next_entity_index: int = 0
    # Items to create on a later day, by table: accounts (extra accounts of an entity), budgets
    # and cards (the ones after an account's first). Cross-day state: slice 5 saves it.
    pending: dict[str, pl.DataFrame] = field(
        default_factory=lambda: {
            "accounts": pl.DataFrame(schema=PENDING_SCHEMA),
            "budgets": pl.DataFrame(schema=CHILD_PENDING_SCHEMA),
            "cards": pl.DataFrame(schema=CHILD_PENDING_SCHEMA),
            "refunds": pl.DataFrame(schema=REFUNDS_SCHEMA),
        }
    )
    # Suspended accounts that will reactivate on their own, and when (a suspension that does not
    # return stays until the account closes). Cross-day state: slice 5 saves it with the world.
    suspension_returns: pl.DataFrame = field(
        default_factory=lambda: pl.DataFrame(schema=RETURNS_SCHEMA)
    )
    # Frozen cards that will unfreeze on their own, and when (cross-day state, saved by slice 5).
    card_unfreezes: pl.DataFrame = field(
        default_factory=lambda: pl.DataFrame(schema=UNFREEZES_SCHEMA)
    )
    # Transactions state (ADR 0005), all cross-day and saved by slice 5: per-account purchase
    # intensity, approved spend per budget/card period, and the settlement queue.
    txn_accounts: pl.DataFrame = field(
        default_factory=lambda: pl.DataFrame(schema=TXN_ACCOUNTS_SCHEMA)
    )
    period_spend: pl.DataFrame = field(
        default_factory=lambda: pl.DataFrame(schema=PERIOD_SPEND_SCHEMA)
    )
    txn_resolutions: pl.DataFrame = field(
        default_factory=lambda: pl.DataFrame(schema=RESOLUTIONS_SCHEMA)
    )
    # Per-day scratch, reset by the loop each day. Not saved.
    # Rows inserted on the current day, by table, for dependent creators.
    emitted: dict[str, pl.DataFrame] = field(default_factory=dict)
    # Home account of each user created today (users have no account column).
    new_user_homes: pl.DataFrame = field(default_factory=lambda: pl.DataFrame(schema=HOMES_SCHEMA))
    # Cards canceled today at expiry that are replaced (full rows of the old cards, with
    # `canceled_at` = the moment the new card is issued); `cards.create` issues the new ones.
    card_reissues: pl.DataFrame = field(default_factory=pl.DataFrame)
    # Rows that landed late or as a later copy wait here until their release date (ADR 0008):
    # per table, the data columns, `_op`, `event_day` and `release_date`. Cross-day state, saved
    # by slice 5. A table with no key has nothing held; `corrupt.Corruptor` creates its frame.
    held_rows: dict[str, pl.DataFrame] = field(default_factory=dict)
    # Current state by table: the latest version of every row emitted so far.
    _current: dict[str, pl.DataFrame] = field(default_factory=dict)

    def insert(self, table: str, df: pl.DataFrame) -> None:
        """Add new rows (already conformed to the spec schema) to the table's current state."""
        if df.height == 0:
            return
        current = self._current.get(table)
        merged = df if current is None else current.vstack(df)
        # vstack leaves one chunk per call; consolidate occasionally to keep scans fast.
        self._current[table] = merged.rechunk() if merged.n_chunks() > 32 else merged

    def update(self, table: str, df: pl.DataFrame) -> None:
        """Replace existing rows with their new versions. Every key must already exist."""
        if df.height == 0:
            return
        pk = self.platform.table(table).primary_key
        current = self._current.get(table, self.table_frame(table))
        kept = current.filter(~pl.col(pk).is_in(df[pk].implode()))
        if kept.height + df.height != current.height:
            raise ValueError(f"{table}: update contains unknown or repeated keys")
        self._current[table] = kept.vstack(df)

    def evict(self, table: str, predicate: pl.Expr) -> None:
        """Drop rows matching `predicate` from the current state (terminal rows nobody reads)."""
        current = self._current.get(table)
        if current is not None:
            self._current[table] = current.filter(~predicate)

    def table_frame(self, table: str) -> pl.DataFrame:
        """Current state of a table (latest version of each primary key)."""
        current = self._current.get(table)
        if current is None:
            return pl.DataFrame(schema=table_schema(self.platform.table(table)))
        return current

    @classmethod
    def create(
        cls,
        spec: Spec,
        platform_name: str,
        start_date: date,
        scale: float,
        seed: int,
    ) -> World:
        platform = spec.platforms[platform_name]
        n_merchants = target_rows(platform.table("merchants"), scale)
        return cls(
            spec=spec,
            platform_name=platform_name,
            platform=platform,
            start_date=start_date,
            scale=scale,
            rng=RunRng(seed),
            pools=build_name_pools(seed, n_merchants),
        )

    def save(self, path: Path, day: date, spec_hash: str) -> None:
        """Write the world as of the end of `day` into the existing folder `path`."""
        for name in SAVED_FRAMES:
            getattr(self, name).write_parquet(path / f"{name}.parquet", compression="snappy")
        for name in SAVED_DICT_FRAMES:
            for key, frame in getattr(self, name).items():
                frame.write_parquet(path / f"{name}.{key}.parquet", compression="snappy")
        manifest = {
            "format_version": FORMAT_VERSION,
            "platform": self.platform_name,
            "seed": self.rng.seed,
            "scale": self.scale,
            "start_date": self.start_date.isoformat(),
            "day": day.isoformat(),
            "spec_hash": spec_hash,
            **{name: getattr(self, name) for name in SAVED_SCALARS},
        }
        (path / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True))

    @classmethod
    def load(cls, path: Path, spec: Spec) -> World:
        """Rebuild the world saved by `save`. Seed, scale and start date come from the manifest."""
        m = json.loads((path / "manifest.json").read_text())
        world = cls.create(
            spec,
            m["platform"],
            date.fromisoformat(m["start_date"]),
            m["scale"],
            m["seed"],
        )
        for name in SAVED_FRAMES:
            setattr(world, name, pl.read_parquet(path / f"{name}.parquet"))
        for name in SAVED_SCALARS:
            setattr(world, name, m[name])
        for name in SAVED_DICT_FRAMES:
            frames = {}
            for f in sorted(path.glob(f"{name}.*.parquet")):
                frames[f.name[len(name) + 1 : -len(".parquet")]] = pl.read_parquet(f)
            setattr(world, name, frames)
        return world


def _check_fields_accounted_for() -> None:
    known = {*SAVED_FRAMES, *SAVED_SCALARS, *SAVED_DICT_FRAMES, *REBUILT_FIELDS, *SCRATCH_FIELDS}
    unknown = {f.name for f in fields(World)} - known
    if unknown:
        raise AssertionError(f"World fields neither saved nor scratch: {sorted(unknown)}")
