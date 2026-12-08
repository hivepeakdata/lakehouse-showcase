"""The canonical forms (fingerprint.py): both engines covered, and the DuckDB side evaluated
locally against the text Athena printed for the same values (checked 2026-12-02, slice 2)."""

import duckdb
import pytest

from lhs_md import fingerprint as fp

# (DuckDB literal, family, the text Athena printed for the same value and type)
ATHENA_PRINTED = [
    ("'héllo'", "text", "héllo"),
    ("42::BIGINT", "int", "42"),
    ("true", "bool", "true"),
    ("DATE '2026-01-02'", "date", "2026-01-02"),
    ("(-0.5)::DECIMAL(18,2)", "decimal", "-0.50"),
    ("0::DECIMAL(38,2)", "decimal", "0.00"),
    ("12345678901234.5::DECIMAL(38,2)", "decimal", "12345678901234.50"),
    # doubles: exact binary value, odd integer times a power of two. The first one is the
    # mart_account_monthly_spend value a decimal(38,9) cast rounded differently.
    ("'0.11849343749999999287'::DOUBLE", "double", "4269176007766793p-55"),
    ("'1.9617033333333331'::DOUBLE", "double", "8834726401011459p-52"),
    ("'0.0005'::DOUBLE", "double", "1152921504606847p-61"),
    ("'1e-10'::DOUBLE", "double", "7737125245533627p-86"),
    ("'-2.5e-7'::DOUBLE", "double", "-4722366482869645p-74"),
    ("'12345678.9'::DOUBLE", "double", "6628035890302157p-29"),
    ("'0.1'::DOUBLE", "double", "3602879701896397p-55"),
    ("1.0::DOUBLE", "double", "1p0"),
    ("8.0::DOUBLE", "double", "1p3"),
    ("0.5::DOUBLE", "double", "1p-1"),
    ("0.0::DOUBLE", "double", "0"),
    ("TIMESTAMP '2026-11-01 12:00:00'", "timestamp", "2026-11-01 12:00:00.000000"),
    ("TIMESTAMP '2026-11-01 12:00:00.1234'", "timestamp", "2026-11-01 12:00:00.123400"),
]

# Every column type silver and gold use (Athena's information_schema and DuckDB's DESCRIBE).
ATHENA_TYPES = [
    "varchar",
    "bigint",
    "boolean",
    "date",
    "decimal(18,2)",
    "decimal(38,2)",
    "double",
    "timestamp(6)",
]
DUCKDB_TYPES = [
    "VARCHAR",
    "BIGINT",
    "BOOLEAN",
    "DATE",
    "DECIMAL(18,2)",
    "DECIMAL(38,2)",
    "DOUBLE",
    "TIMESTAMP",
]


@pytest.mark.parametrize("literal,family,expected", ATHENA_PRINTED)
def test_duckdb_canonical_text_equals_athenas(literal, family, expected):
    con = duckdb.connect()
    expr = fp.duckdb_canonical("v", family)
    assert con.execute(f"SELECT {expr} FROM (SELECT {literal} AS v)").fetchone()[0] == expected


def test_null_is_marked_in_both_engines():
    con = duckdb.connect()
    for family in fp.FAMILIES:
        expr = fp.duckdb_canonical("v", family)
        assert con.execute(f"SELECT {expr} FROM (SELECT NULL AS v)").fetchone()[0] == "\x1e"
        assert fp.athena_canonical("v", family).endswith(", chr(30))")


def test_both_engines_map_the_same_types_to_the_same_families():
    assert [fp.athena_family(t) for t in ATHENA_TYPES] == [
        fp.duckdb_family(t) for t in DUCKDB_TYPES
    ]
    assert set(map(fp.athena_family, ATHENA_TYPES)) == set(fp.FAMILIES)


def test_unknown_type_fails_instead_of_guessing():
    with pytest.raises(ValueError):
        fp.athena_family("timestamp(6) with time zone")
    with pytest.raises(ValueError):
        fp.duckdb_family("TIMESTAMP WITH TIME ZONE")


def test_duckdb_row_hash_sum_is_the_md5_prefix():
    # 'héllo' alone: Athena's from_base(substr(md5 hex, 1, 8), 16) gave 3192973383.
    t = fp.Table("s", "t", 1)
    sql = fp.duckdb_sql(t, [("v", "text")], "db")
    sql = sql.replace('FROM db."s"."t" AT (VERSION => 1)', "FROM (SELECT 'héllo' AS v)")
    assert duckdb.connect().execute(sql).fetchone() == (1, 3192973383)


def test_both_read_the_pinned_snapshot_and_quote_columns():
    t = fp.Table("lhs_gold", "dim_user", 123)
    cols = [("a", "int"), ('we"ird', "text")]
    assert fp.athena_sql(t, cols).endswith('FROM "lhs_gold"."dim_user" FOR VERSION AS OF 123')
    assert fp.duckdb_sql(t, cols, "lhs").endswith(
        'FROM lhs."lhs_gold"."dim_user" AT (VERSION => 123)'
    )
    assert '"we""ird"' in fp.athena_sql(t, cols) and '"we""ird"' in fp.duckdb_sql(t, cols, "lhs")


def _meta(*snaps: tuple[int, int | None, str, int]) -> dict:
    return {
        "snapshots": [
            {
                "snapshot-id": sid,
                **({"parent-snapshot-id": parent} if parent is not None else {}),
                "summary": {"operation": op, "total-records": str(rows)},
            }
            for sid, parent, op, rows in snaps
        ]
    }


def test_older_snapshot_skips_a_compaction_to_the_last_data_change():
    meta = _meta((1, None, "append", 100), (2, 1, "overwrite", 120), (3, 2, "replace", 120))
    assert fp.older_snapshot(meta, 3) == 1


def test_older_snapshot_is_the_parent_after_a_merge():
    meta = _meta((1, None, "append", 100), (2, 1, "overwrite", 120))
    assert fp.older_snapshot(meta, 2) == 1


def test_older_snapshot_is_none_without_older_data():
    assert fp.older_snapshot(_meta((1, None, "append", 100)), 1) is None
    # an expired ancestor (VACUUM) ends the walk
    assert fp.older_snapshot(_meta((2, 1, "replace", 100)), 2) is None
    assert fp.older_snapshot(_meta((1, None, "append", 100)), 9) is None
