"""Athena as lhs-agent: one query in the lhs-agent workgroup, its rows capped (D4, D5)."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any

from lhs_agent import config


class QueryFailed(RuntimeError):
    """Athena refused or failed the query; the message is Athena's (or IAM's) reason."""


@dataclass
class QueryResult:
    sql: str
    query_id: str
    columns: list[str]
    types: list[str]
    rows: list[list[str | None]]
    truncated: bool  # more rows existed than were returned
    bytes_scanned: int
    elapsed_ms: int
    extra: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "columns": self.columns,
            "types": self.types,
            "rows": self.rows,
            "row_count": len(self.rows),
            "truncated": self.truncated,
            "bytes_scanned": self.bytes_scanned,
            "query_id": self.query_id,
            "sql": self.sql,
        }


def first_line(err: Exception | str) -> str:
    return str(err).strip().splitlines()[0][:400] if str(err).strip() else repr(err)


class AthenaRunner:
    def __init__(
        self,
        client: Any,
        workgroup: str = config.WORKGROUP,
        database: str = config.DATABASE,
        poll_s: float = 0.5,
        timeout_s: float = config.QUERY_TIMEOUT_S,
        sleep=time.sleep,
    ) -> None:
        self.client = client
        self.workgroup = workgroup
        self.database = database
        self.poll_s = poll_s
        self.timeout_s = timeout_s
        self.sleep = sleep

    def run(self, sql: str, max_rows: int = config.RETURN_ROWS) -> QueryResult:
        """Runs `sql` as it is (callers check it first) and returns at most `max_rows` rows."""
        try:
            qid = self.client.start_query_execution(
                QueryString=sql,
                QueryExecutionContext={"Catalog": "AwsDataCatalog", "Database": self.database},
                WorkGroup=self.workgroup,
            )["QueryExecutionId"]
        except Exception as e:
            raise QueryFailed(first_line(e)) from e

        waited = 0.0
        while True:
            q = self.client.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
            state = q["Status"]["State"]
            if state == "SUCCEEDED":
                break
            if state in ("FAILED", "CANCELLED"):
                raise QueryFailed(first_line(q["Status"].get("StateChangeReason", state)))
            if waited >= self.timeout_s:
                self.client.stop_query_execution(QueryExecutionId=qid)
                raise QueryFailed(f"query timed out after {self.timeout_s:.0f} s and was stopped")
            self.sleep(self.poll_s)
            waited += self.poll_s

        stats = q.get("Statistics", {})
        columns: list[str] = []
        types: list[str] = []
        rows: list[list[str | None]] = []
        truncated = False
        token = None
        first_page = True
        while True:
            kwargs = {"QueryExecutionId": qid, "MaxResults": 1000}
            if token:
                kwargs["NextToken"] = token
            page = self.client.get_query_results(**kwargs)
            rs = page["ResultSet"]
            data = [[d.get("VarCharValue") for d in r["Data"]] for r in rs["Rows"]]
            if first_page:
                meta = rs["ResultSetMetadata"]["ColumnInfo"]
                columns = [c["Name"] for c in meta]
                types = [c["Type"] for c in meta]
                data = data[1:]  # the header row
                first_page = False
            room = max_rows - len(rows)
            if len(data) > room:
                rows += data[:room]
                truncated = True
                break
            rows += data
            token = page.get("NextToken")
            if not token:
                break
            if len(rows) >= max_rows:
                truncated = True
                break
        return QueryResult(
            sql=sql,
            query_id=qid,
            columns=columns,
            types=types,
            rows=rows,
            truncated=truncated,
            bytes_scanned=int(stats.get("DataScannedInBytes", 0)),
            elapsed_ms=int(stats.get("TotalExecutionTimeInMillis", 0)),
        )
