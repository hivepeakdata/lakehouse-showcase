"""Fakes for Glue, Athena and dbt's parse output: no AWS, no model, no network."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from lhs_agent.athena import AthenaRunner
from lhs_agent.catalog import Catalog, DbtManifest
from lhs_agent.config import DEFAULT_TOOLS, ToolConfig
from lhs_agent.tools import LakehouseTools


class EntityNotFoundException(Exception):
    pass


class FakeGlue:
    class exceptions:
        EntityNotFoundException = EntityNotFoundException

    def __init__(self, tables: dict[str, dict[str, Any]]) -> None:
        self.tables = tables

    def get_paginator(self, name: str):
        assert name == "get_tables"
        glue = self

        class P:
            def paginate(self, DatabaseName: str):
                assert DatabaseName == "lhs_gold"
                yield {"TableList": list(glue.tables.values())}

        return P()

    def get_table(self, DatabaseName: str, Name: str):
        assert DatabaseName == "lhs_gold"
        if Name not in self.tables:
            raise EntityNotFoundException(Name)
        return {"Table": self.tables[Name]}


def glue_table(name: str, cols: list[tuple[str, str]], **extra) -> dict[str, Any]:
    return {
        "Name": name,
        "StorageDescriptor": {"Columns": [{"Name": c, "Type": t} for c, t in cols]},
        **extra,
    }


GLUE_TABLES = {
    "dim_user": glue_table(
        "dim_user",
        [("user_key", "string"), ("email", "string"), ("is_unknown_member", "boolean")],
    ),
    "fct_transactions": glue_table(
        "fct_transactions",
        [("transaction_key", "string"), ("account_key", "string"), ("amount", "decimal(18,2)")],
        Description="from glue",
    ),
}


def _test(uid: str, kind: str, col: str, depends: list[str], **kwargs) -> dict[str, Any]:
    return {
        "resource_type": "test",
        "attached_node": uid,
        "column_name": col,
        "test_metadata": {"name": kind, "kwargs": {"column_name": col, **kwargs}},
        "depends_on": {"nodes": depends},
    }


def _model(name: str, desc: str, version: str, cols: dict[str, tuple[str, str | None]]):
    return {
        "unique_id": f"model.lhs.{name}",
        "name": name,
        "resource_type": "model",
        "original_file_path": f"models/gold/{name}.sql",
        "description": desc,
        "config": {"meta": {"contract_version": version}},
        "columns": {
            c: {"description": d, "config": {"meta": {"pii": p} if p else {}}}
            for c, (d, p) in cols.items()
        },
    }


MANIFEST = {
    "nodes": {
        "model.lhs.dim_user": _model(
            "dim_user",
            "Users, type 1.",
            "2.0",
            {
                "user_key": ("The user's id.", None),
                "email": ("First letter, *** and the domain.", "direct"),
                "is_unknown_member": ("True on the unknown member.", None),
            },
        ),
        "model.lhs.fct_transactions": _model(
            "fct_transactions",
            "One row per transaction.",
            "1.0",
            {"transaction_key": ("The id.", None), "account_key": ("The account.", None)},
        ),
        "model.lhs.dim_user_pii": {
            **_model("dim_user_pii", "Raw.", "1.0", {}),
            "original_file_path": "models/gold_pii/dim_user_pii.sql",
        },
        "model.lhs.dim_account": _model("dim_account", "Accounts.", "1.1", {}),
        "t1": _test("model.lhs.dim_user", "unique", "user_key", ["model.lhs.dim_user"]),
        "t2": _test("model.lhs.dim_user", "not_null", "user_key", ["model.lhs.dim_user"]),
        "t3": _test("model.lhs.dim_user", "not_null", "is_unknown_member", ["model.lhs.dim_user"]),
        "t5": {
            "resource_type": "test",
            "attached_node": "model.lhs.fct_transactions",
            "column_name": None,
            "test_metadata": {
                "name": "unique_combination",
                "kwargs": {"columns": ["account_key", "transaction_key"]},
            },
            "depends_on": {"nodes": ["model.lhs.fct_transactions"]},
        },
        "t4": _test(
            "model.lhs.fct_transactions",
            "relationships",
            "account_key",
            ["model.lhs.dim_account", "model.lhs.fct_transactions"],
            to="ref('dim_account')",
            field="account_key",
        ),
    }
}

SEMANTIC_MANIFEST = {
    "semantic_models": [
        {
            "name": "transactions",
            "node_relation": {"alias": "fct_transactions"},
            "primary_entity": "transaction",
            "entities": [{"name": "account", "type": "foreign"}],
            "dimensions": [{"name": "status"}],
            "measures": [{"name": "spend_amount", "agg": "sum", "expr": "amount"}],
            "defaults": {"agg_time_dimension": "transaction_at"},
        },
        {
            "name": "accounts",
            "node_relation": {"alias": "dim_account"},
            "primary_entity": "account",
            "entities": [],
            "dimensions": [{"name": "industry_naics"}],
            "measures": [],
            "defaults": {"agg_time_dimension": None},
        },
    ],
    "metrics": [
        {
            "name": "spend",
            "label": "Spend",
            "description": "Approved purchases less approved refunds.",
            "type": "simple",
            "type_params": {"input_measures": [{"name": "spend_amount"}]},
        }
    ],
}


@pytest.fixture
def dbt_target(tmp_path: Path) -> Path:
    (tmp_path / "manifest.json").write_text(json.dumps(MANIFEST))
    (tmp_path / "semantic_manifest.json").write_text(json.dumps(SEMANTIC_MANIFEST))
    return tmp_path


class FakeAthena:
    """Answers start/get/results like Athena; `script` maps a SQL substring to an outcome."""

    def __init__(self) -> None:
        self.started: list[dict[str, Any]] = []
        self.fail: dict[str, str] = {}
        self.refuse: dict[str, str] = {}
        self.rows: list[list[str]] = [["1"]]
        self.columns = [("n", "bigint")]
        self.page = 1000

    def start_query_execution(self, **kw):
        for needle, msg in self.refuse.items():
            if needle in kw["QueryString"]:
                raise RuntimeError(msg)
        self.started.append(kw)
        return {"QueryExecutionId": f"q{len(self.started)}"}

    def get_query_execution(self, QueryExecutionId):
        sql = self.started[int(QueryExecutionId[1:]) - 1]["QueryString"]
        for needle, msg in self.fail.items():
            if needle in sql:
                return {"QueryExecution": {"Status": {"State": "FAILED", "StateChangeReason": msg}}}
        return {
            "QueryExecution": {
                "Status": {"State": "SUCCEEDED"},
                "Statistics": {"DataScannedInBytes": 1234, "TotalExecutionTimeInMillis": 50},
            }
        }

    def get_query_results(self, QueryExecutionId, MaxResults, NextToken=None):
        header = [[c for c, _ in self.columns]]
        all_rows = header + self.rows
        start = int(NextToken or 0)
        chunk = all_rows[start : start + self.page]
        nxt = start + self.page
        out = {
            "ResultSet": {
                "Rows": [{"Data": [{"VarCharValue": v} for v in r]} for r in chunk],
                "ResultSetMetadata": {
                    "ColumnInfo": [{"Name": c, "Type": t} for c, t in self.columns]
                },
            }
        }
        if nxt < len(all_rows):
            out["NextToken"] = str(nxt)
        return out

    def stop_query_execution(self, QueryExecutionId):
        pass


@pytest.fixture
def athena() -> FakeAthena:
    return FakeAthena()


@pytest.fixture
def make_tools(dbt_target: Path, athena: FakeAthena):
    def make(tool_config: ToolConfig = DEFAULT_TOOLS) -> LakehouseTools:
        catalog = Catalog(FakeGlue(GLUE_TABLES), DbtManifest(dbt_target), tool_config,
                          dbt_target=dbt_target)  # fmt: skip
        return LakehouseTools(catalog, AthenaRunner(athena, sleep=lambda s: None), tool_config)

    return make
