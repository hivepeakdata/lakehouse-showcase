"""Finding landing files and the strict footer check (D5). No Spark."""

from __future__ import annotations

import shutil
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lhs_bronze.landing import Landing, SchemaMismatch, check_files, schema_problems
from tests.conftest import PLATFORM

DAY = date(2024, 6, 20)
DRIFT = date(2024, 7, 1)


def first_file(root: Path, table: str, day: date) -> Path:
    return sorted((root / PLATFORM / table / f"dt={day}").glob("*.parquet"))[0]


def test_real_landing_files_match_the_spec(landing_root, spec):
    landing = Landing.open(landing_root, PLATFORM)
    for table in spec.tables.values():
        files = landing.table_files(table.name)
        assert check_files(landing, spec, table, files) >= 0


def test_day_files_of_a_missing_folder_is_empty(landing_root):
    assert Landing.open(landing_root, PLATFORM).day_files("transactions", date(1999, 1, 1)) == []


def test_table_files_are_grouped_by_landing_day(landing_root):
    by_day = Landing.open(landing_root, PLATFORM).table_files("transactions")
    assert DAY in by_day and DRIFT in by_day
    assert all(f"dt={d}" in p for d, paths in by_day.items() for p in paths)


@pytest.mark.parametrize(
    "change, message",
    [
        (lambda t: t.append_column("surprise", pa.array(["x"] * t.num_rows)), "unexpected column"),
        (lambda t: t.drop_columns(["status"]), "missing column 'status'"),
        (
            lambda t: t.set_column(
                t.schema.get_field_index("amount"), "amount", t["amount"].cast(pa.float64())
            ),
            "column 'amount' is double",
        ),
    ],
    ids=["extra", "missing", "retyped"],
)
def test_changed_file_fails_the_check(landing_copy, spec, change, message):
    path = first_file(landing_copy, "transactions", DAY)
    pq.write_table(change(pq.read_table(path)), path)
    landing = Landing.open(landing_copy, PLATFORM)
    t = spec.table("transactions")
    with pytest.raises(SchemaMismatch, match=message):
        check_files(landing, spec, t, {DAY: landing.day_files("transactions", DAY)})


def test_wrong_merchant_column_for_the_landing_day_fails(landing_copy, spec):
    """A post-rename file under a pre-rename landing day is a mismatch, not 'either is fine'."""
    src = first_file(landing_copy, "transactions", DRIFT)
    shutil.copy(src, src.parents[1] / f"dt={DAY}" / "part-00099.parquet")
    landing = Landing.open(landing_copy, PLATFORM)
    with pytest.raises(SchemaMismatch, match="missing column 'merchant_name'"):
        check_files(
            landing,
            spec,
            spec.table("transactions"),
            {DAY: landing.day_files("transactions", DAY)},
        )


def test_schema_problems_lists_each_difference(spec):
    expected = [("id", "uuid"), ("amount", "decimal(18,2)"), ("at", "timestamp_utc")]
    actual = pa.schema(
        [("id", pa.large_string()), ("amount", pa.decimal128(18, 3)), ("extra", pa.int64())]
    )
    problems = schema_problems(expected, actual)
    assert "missing column 'at'" in problems
    assert "unexpected column 'extra'" in problems
    assert any(p.startswith("column 'amount'") for p in problems)
    assert len(problems) == 3
