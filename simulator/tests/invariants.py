"""Invariant checks shared by the real tests and their "guard" tests.

Each check takes the raw emitted rows of one table (every version, not deduplicated) and
asserts. Guard tests feed a deliberately broken frame to the same function and expect it to
fail, so weakening a check here also breaks its guard.
"""

from __future__ import annotations

import polars as pl

BATCH_DAY = pl.col("_batch_id").str.extract(r"(\d{8})$").str.to_date("%Y%m%d")


def assert_primary_keys_valid(raw: pl.DataFrame, pk: str) -> None:
    """Invariant 1: every key is inserted exactly once; later versions are updates."""
    assert raw.height > 0
    assert raw[pk].null_count() == 0
    inserts = raw.filter(pl.col("_op") == "insert")
    assert inserts[pk].n_unique() == inserts.height, "a key was inserted more than once"
    assert raw.group_by(pk, "_batch_id").len()["len"].max() == 1, "a batch repeats a key"
    updates = raw.filter(pl.col("_op") == "update")
    assert set(updates[pk]) <= set(inserts[pk]), "an update has no insert"


def assert_update_timestamps(
    raw: pl.DataFrame,
    pk: str,
    status_col: str | None = "status",
    status_changed_col: str = "status_changed_at",
) -> None:
    """Invariant 11: an update's `updated_at` is on its batch day and later than the previous
    version's. If the update changed `status_col`, `status_changed_col` obeys the same two rules.
    Tables without a status (users, memberships) pass `status_col=None`."""
    versions = (
        raw.with_columns(batch_day=BATCH_DAY)
        .sort(pk, "_extracted_at")
        .with_columns(prev_updated_at=pl.col("updated_at").shift(1).over(pk))
    )
    updates = versions.filter(pl.col("_op") == "update")
    assert updates.height > 0, "no updates to check"
    assert (updates["updated_at"].dt.date() == updates["batch_day"]).all(), (
        "updated_at is not on the batch day"
    )
    assert (updates["updated_at"] > updates["prev_updated_at"]).all(), (
        "updated_at did not move forward"
    )
    if status_col is None:
        return
    versions = versions.with_columns(
        prev_status_changed_at=pl.col(status_changed_col).shift(1).over(pk),
        prev_status=pl.col(status_col).shift(1).over(pk),
    )
    changed = versions.filter(
        (pl.col("_op") == "update") & (pl.col(status_col) != pl.col("prev_status"))
    )
    assert (changed[status_changed_col].dt.date() == changed["batch_day"]).all(), (
        f"{status_changed_col} is not on the batch day"
    )
    assert (changed[status_changed_col] > changed["prev_status_changed_at"]).all(), (
        f"{status_changed_col} did not move forward"
    )
    unchanged = versions.filter(
        (pl.col("_op") == "update") & (pl.col(status_col) == pl.col("prev_status"))
    )
    assert (unchanged[status_changed_col] == unchanged["prev_status_changed_at"]).all(), (
        f"{status_changed_col} changed without a status change"
    )
