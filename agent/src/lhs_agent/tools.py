"""The agent's four tools (D4), written once and served two ways: by the MCP server
(server.py, for Claude Code and Claude Desktop) and to the Anthropic SDK's tool runner on the
Bedrock client (model.py, for slice 4's evaluation). Each tool returns JSON text.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from lhs_agent import config
from lhs_agent.athena import AthenaRunner, QueryFailed
from lhs_agent.catalog import Catalog, CatalogError
from lhs_agent.sql_guard import GuardError, check_and_limit


class AgentToolError(Exception):
    """A tool call that failed in a way the model should read and recover from."""


DOCS = {
    "list_tables": (
        "List the tables of lhs_gold, the lakehouse's gold layer (an expense-management "
        "product: accounts, cards, users, merchants, budgets, transactions and monthly marts), "
        "with a one-line description of each. Start here."
    ),
    "describe_table": (
        "Describe one lhs_gold table: its columns with types and descriptions, its unique "
        "keys, which columns reference other tables (join paths), each column's pii class, "
        "and its contract version. Read it before querying a table."
    ),
    "list_metrics": (
        "List the business metrics defined once in the semantic layer (dbt MetricFlow): "
        "each metric's meaning, the gold table it reads, its measures as SQL expressions, "
        "a ratio's formula, its time dimension and the dimensions it can be grouped by. "
        "Use these definitions when a question names a metric such as spend or refund rate."
    ),
    "run_query": (
        "Run one read-only Athena (Trino SQL) query on lhs_gold and return its rows as JSON. "
        "Only a single SELECT or WITH ... SELECT statement is accepted. A LIMIT of at most "
        f"{config.QUERY_ROW_LIMIT} is applied and at most {config.RETURN_ROWS} rows are "
        "returned, so aggregate in SQL instead of fetching raw rows. Tables are in lhs_gold "
        "(qualify them, e.g. lhs_gold.fct_transactions). Each query is billed by bytes scanned "
        "and refused above the workgroup's cutoff."
    ),
}


@dataclass
class QueryLog:
    """Every query the tools ran, for the demo's record and slice 4's per-question numbers."""

    entries: list[dict[str, Any]] = field(default_factory=list)


class LakehouseTools:
    def __init__(
        self,
        catalog: Catalog,
        athena: AthenaRunner,
        tool_config: config.ToolConfig = config.DEFAULT_TOOLS,
    ) -> None:
        self.catalog = catalog
        self.athena = athena
        self.tool_config = tool_config
        self.log = QueryLog()

    def list_tables(self) -> str:
        return _dumps({"database": config.DATABASE, "tables": self.catalog.list_tables()})

    def describe_table(self, table: str) -> str:
        try:
            return _dumps(self.catalog.describe_table(table))
        except CatalogError as e:
            raise AgentToolError(str(e)) from e

    def list_metrics(self) -> str:
        if not self.tool_config.metrics:
            raise AgentToolError("metrics are not available in this configuration")
        try:
            return _dumps({"metrics": self.catalog.list_metrics()})
        except CatalogError as e:
            raise AgentToolError(str(e)) from e

    def run_query(self, sql: str) -> str:
        entry: dict[str, Any] = {"submitted": sql}
        self.log.entries.append(entry)
        try:
            checked = check_and_limit(sql, config.QUERY_ROW_LIMIT)
        except GuardError as e:
            entry["refused"] = str(e)
            raise AgentToolError(f"query refused: {e}") from e
        entry["sql"] = checked
        try:
            result = self.athena.run(checked)
        except QueryFailed as e:
            entry["failed"] = str(e)
            raise AgentToolError(f"query failed: {e}") from e
        entry.update(
            query_id=result.query_id,
            rows=len(result.rows),
            bytes_scanned=result.bytes_scanned,
            elapsed_ms=result.elapsed_ms,
        )
        return _dumps(result.as_dict())

    def functions(self) -> list[Callable[..., str]]:
        """The tool functions, named and documented as the model sees them."""

        def list_tables() -> str:
            return self.list_tables()

        def describe_table(table: str) -> str:
            """
            Args:
                table: A table name from list_tables, e.g. fct_transactions.
            """
            return self.describe_table(table)

        def list_metrics() -> str:
            return self.list_metrics()

        def run_query(sql: str) -> str:
            """
            Args:
                sql: One SELECT or WITH ... SELECT statement in Trino SQL.
            """
            return self.run_query(sql)

        fns = [list_tables, describe_table, list_metrics, run_query]
        if not self.tool_config.metrics:
            fns.remove(list_metrics)
        return fns


def _dumps(value: Any) -> str:
    return json.dumps(value, default=str, separators=(",", ":"))
