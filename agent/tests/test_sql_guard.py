import pytest

from lhs_agent.sql_guard import GuardError, check_and_limit


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1",
        "select count(*) from lhs_gold.dim_user;",
        "WITH a AS (SELECT 1 AS x) SELECT x FROM a",
        "SELECT 'drop table x; insert' AS s",  # keywords and ; inside a literal
        'SELECT "comment" FROM t',  # a quoted identifier that is a keyword
        "-- a comment\nSELECT 1 /* delete */",
    ],
)
def test_allowed(sql: str) -> None:
    assert check_and_limit(sql, 100).startswith(("SELECT", "WITH", "select"))


@pytest.mark.parametrize(
    ("sql", "reason"),
    [
        ("CREATE TABLE lhs_gold.x AS SELECT 1", "only a SELECT"),
        ("INSERT INTO t SELECT 1", "only a SELECT"),
        ("UNLOAD (SELECT 1) TO 's3://b/' WITH (format = 'PARQUET')", "only a SELECT"),
        ("DROP TABLE t", "only a SELECT"),
        ("SHOW TABLES", "only a SELECT"),
        ("SELECT 1; DROP TABLE t", "one statement"),
        ("WITH a AS (SELECT 1) INSERT INTO t SELECT * FROM a", "INSERT"),
        ("SELECT * FROM t WHERE x IN (DELETE FROM t)", "DELETE"),
        ("", "empty"),
        ("-- only a comment", "empty"),
        ("SELECT (1", "parentheses"),
        ("SELECT 'open", "unterminated"),
        ("SELECT 1 /* open", "unterminated"),
    ],
)
def test_refused(sql: str, reason: str) -> None:
    with pytest.raises(GuardError, match=reason):
        check_and_limit(sql, 100)


def test_limit_added() -> None:
    assert (
        check_and_limit("SELECT a FROM t ORDER BY a", 100)
        == "SELECT a FROM t ORDER BY a\nLIMIT 100"
    )


def test_limit_lowered_and_kept() -> None:
    assert check_and_limit("SELECT a FROM t LIMIT 5000", 100) == "SELECT a FROM t LIMIT 100"
    assert check_and_limit("SELECT a FROM t LIMIT 5", 100) == "SELECT a FROM t LIMIT 5"
    assert check_and_limit("SELECT a FROM t LIMIT ALL", 100) == "SELECT a FROM t LIMIT 100"


def test_inner_limit_does_not_count() -> None:
    sql = "SELECT * FROM (SELECT a FROM t LIMIT 5000) s"
    assert check_and_limit(sql, 100).endswith("\nLIMIT 100")


def test_offset_is_wrapped() -> None:
    out = check_and_limit("SELECT a FROM t ORDER BY a OFFSET 10", 100)
    assert out.startswith("SELECT * FROM (\n") and out.endswith(") AS limited LIMIT 100")


def test_comments_removed() -> None:
    assert check_and_limit("SELECT 1 -- note", 10) == "SELECT 1\nLIMIT 10"
