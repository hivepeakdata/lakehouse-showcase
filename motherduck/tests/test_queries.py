from lhs_md.queries import QUERIES, athena_cost, for_duckdb


def test_queries_qualify_gold_with_the_database_for_duckdb():
    sql = "SELECT * FROM lhs_gold.dim_user AS u JOIN lhs_gold.dim_card c ON TRUE"
    assert for_duckdb(sql, "lhs") == (
        "SELECT * FROM lhs.lhs_gold.dim_user AS u JOIN lhs.lhs_gold.dim_card c ON TRUE"
    )


def test_every_showcase_query_reads_only_gold():
    files = sorted(QUERIES.glob("*.sql"))
    assert len(files) == 3
    for f in files:
        sql = f.read_text()
        assert sql.startswith("-- ")  # the first line identifies it in MotherDuck's history
        assert "lhs_gold." in sql and "lhs_silver" not in sql and "lhs_truth" not in sql


def test_athena_bills_at_least_ten_megabytes():
    assert athena_cost(0) == athena_cost(10 * 1024**2) > 0
    assert athena_cost(1024**4) == 5.0
