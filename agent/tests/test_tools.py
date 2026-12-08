import json

import pytest

from lhs_agent import config
from lhs_agent.config import ToolConfig
from lhs_agent.tools import AgentToolError


def test_list_tables(make_tools) -> None:
    out = json.loads(make_tools().list_tables())
    assert out["database"] == "lhs_gold"
    assert out["tables"] == [
        {"table": "dim_user", "description": "Users, type 1."},
        {"table": "fct_transactions", "description": "One row per transaction."},
    ]


def test_describe_table(make_tools) -> None:
    out = json.loads(make_tools().describe_table("lhs_gold.dim_user"))
    assert out["table"] == "lhs_gold.dim_user"
    assert out["contract_version"] == "2.0"
    assert out["unique_keys"] == [["user_key"]]
    email = next(c for c in out["columns"] if c["name"] == "email")
    assert email == {
        "name": "email",
        "type": "string",
        "description": "First letter, *** and the domain.",
        "pii": "direct",
    }


def test_describe_table_references(make_tools) -> None:
    out = json.loads(make_tools().describe_table("fct_transactions"))
    assert out["references"] == {"account_key": "dim_account.account_key"}
    assert out["unique_keys"] == [["account_key", "transaction_key"]]  # a unique_combination
    assert out["description"] == "One row per transaction."  # dbt's text over Glue's


def test_describe_table_unknown_and_invalid(make_tools) -> None:
    tools = make_tools()
    with pytest.raises(AgentToolError, match="does not exist"):
        tools.describe_table("dim_user_pii")  # in the manifest, not in lhs_gold: not visible
    with pytest.raises(AgentToolError, match="not a table name"):
        tools.describe_table("lhs_gold_pii.dim_user_pii")


def test_names_only_arm(make_tools) -> None:
    tools = make_tools(ToolConfig(descriptions=False, metrics=False))
    assert json.loads(tools.list_tables())["tables"][0] == {"table": "dim_user"}
    out = json.loads(tools.describe_table("dim_user"))
    assert out == {
        "table": "lhs_gold.dim_user",
        "columns": [
            {"name": "user_key", "type": "string"},
            {"name": "email", "type": "string"},
            {"name": "is_unknown_member", "type": "boolean"},
        ],
    }
    assert [f.__name__ for f in tools.functions()] == ["list_tables", "describe_table", "run_query"]
    with pytest.raises(AgentToolError):
        tools.list_metrics()


def test_list_metrics_reuses_slice_2_catalog(make_tools) -> None:
    (metric,) = json.loads(make_tools().list_metrics())["metrics"]
    assert metric["name"] == "spend"
    assert metric["model"] == "fct_transactions"
    assert metric["measures"] == [{"name": "spend_amount", "agg": "sum", "expr": "amount"}]
    assert "account__industry_naics" in metric["dimensions"]


def test_run_query(make_tools, athena) -> None:
    tools = make_tools()
    out = json.loads(tools.run_query("SELECT count(*) AS n FROM lhs_gold.dim_user"))
    assert out["rows"] == [["1"]] and out["columns"] == ["n"] and not out["truncated"]
    sent = athena.started[0]
    assert sent["WorkGroup"] == "lhs-agent"
    assert sent["QueryExecutionContext"]["Database"] == "lhs_gold"
    assert sent["QueryString"].endswith(f"LIMIT {config.QUERY_ROW_LIMIT}")
    assert tools.log.entries[0]["bytes_scanned"] == 1234


def test_run_query_caps_rows_across_pages(make_tools, athena) -> None:
    athena.rows = [[str(i)] for i in range(250)]
    athena.page = 60
    out = json.loads(make_tools().run_query("SELECT n FROM lhs_gold.t"))
    assert out["row_count"] == config.RETURN_ROWS and out["truncated"]
    assert out["rows"][0] == ["0"] and out["rows"][-1] == [str(config.RETURN_ROWS - 1)]


def test_run_query_refused_never_reaches_athena(make_tools, athena) -> None:
    tools = make_tools()
    with pytest.raises(AgentToolError, match="query refused"):
        tools.run_query("CREATE TABLE lhs_gold.x AS SELECT 1")
    assert athena.started == []
    assert "refused" in tools.log.entries[0]


def test_run_query_failure_message(make_tools, athena) -> None:
    athena.fail["lhs_gold_pii"] = "Permission denied on S3 path: s3://lhs-x-lakehouse/..."
    athena.refuse["lhs_truth"] = "AccessDeniedException: User is not authorized to glue:GetTable"
    tools = make_tools()
    with pytest.raises(AgentToolError, match="Permission denied on S3 path"):
        tools.run_query("SELECT * FROM lhs_gold_pii.dim_user_pii")
    with pytest.raises(AgentToolError, match="not authorized"):
        tools.run_query("SELECT * FROM lhs_truth.users")
