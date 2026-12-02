from lhs_md.cli import refresh_sql, s3_secret_sql, setup_sql

CREDS = {"AccessKeyId": "AKIA", "SecretAccessKey": "s'x", "SessionToken": "tok"}


def test_secret_in_motherduck_carries_session_token_and_region():
    sql = s3_secret_sql(CREDS, in_motherduck=True)
    assert "IN MOTHERDUCK" in sql and "SESSION_TOKEN 'tok'" in sql and "us-west-2" in sql
    assert "'s''x'" in sql  # quotes escaped


def test_local_secret_is_session_only():
    assert "IN MOTHERDUCK" not in s3_secret_sql(CREDS, in_motherduck=False)


def test_setup_is_read_only_glue_attach():
    sql = setup_sql("123456789012")
    assert "endpoint_type 'glue'" in sql and "warehouse '123456789012'" in sql
    assert "read_only true" in sql


def test_refresh_replaces_secret_before_recreating_database():
    secret, drop, create = refresh_sql(CREDS, "123456789012")
    assert secret.startswith("CREATE OR REPLACE SECRET lhs_s3 IN MOTHERDUCK")
    assert drop == "DROP DATABASE IF EXISTS lhs"
    assert create.startswith("CREATE DATABASE lhs (TYPE ICEBERG")
