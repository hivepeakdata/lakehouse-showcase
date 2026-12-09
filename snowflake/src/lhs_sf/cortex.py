"""Cortex Analyst as a backend of the evaluation's harness (D8, slice 5; ADR 0047).

Each question's text, and nothing else, goes to Cortex Analyst's REST API with the semantic view
(`POST /api/v2/cortex/analyst/message`). Cortex returns text and, usually, one SQL statement; it
doesn't run it. The harness runs it as LHS_CORTEX (role LHS_ANALYST, read-only) on LHS_WH and
reads the answer from the result by fixed rules, the same for every question of a kind:

- count, money, rate: one row; the last numeric cell (measures come after the labels they group);
- date / month: one row; the first date or timestamp cell (or a text cell shaped like one);
- list: the rows in order, the first text cell of each;
- money_list: the rows in order, the last numeric cell of each.

That becomes an `ANSWER:` line and is scored by score.py's rules, unchanged. A result of the
wrong shape (two rows for a single answer) has no ANSWER line and is wrong. The behaviour
questions are graded by the same grader as the agent's, on Cortex's text, its suggestions, its
SQL and the first rows of its result.

Authentication is a key-pair JWT for LHS_CORTEX (~/.snowflake/, never in the repo); the API runs
as the user's default role, LHS_ANALYST.
"""

from __future__ import annotations

import base64
import datetime as dt
import hashlib
import json
import re
import time
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any

import jwt
import requests
from cryptography.hazmat.primitives import serialization
from snowflake.connector.errors import Error as SnowflakeError

from lhs_sf import config
from lhs_sf.conn import connect, settings

RESULT_ROWS = 100  # rows fetched from a result (the agent's run_query returns at most 100)
REPLY_ROWS = 20  # rows shown in the reply the grader reads
HTTP_TIMEOUT_S = 120


class CortexError(Exception):
    """An API call that failed (not HTTP 200): recorded as an error, and not billed."""


@dataclass
class CortexUsage:
    """Usage in the harness's shape: tokens are Snowflake's, not reported, so zero."""

    messages: int = 0
    warehouse_s: float = 0.0
    input: int = 0
    output: int = 0
    cache_write: int = 0
    cache_read: int = 0
    requests: int = 0

    @property
    def credits(self) -> float:
        wh = self.warehouse_s / 3600 * config.WAREHOUSE_CREDITS_PER_HOUR
        return self.messages * config.CORTEX_CREDITS_PER_MESSAGE + wh

    @property
    def cost_usd(self) -> float:
        """At on-demand list price; on the trial these are free credits (the cap counts them)."""
        return self.credits * config.USD_PER_CREDIT


@dataclass
class CortexAnswer:
    question: str
    text: str
    stop_reason: str | None
    usage: CortexUsage
    queries: list[dict[str, Any]]
    elapsed_s: float
    raw: dict[str, Any] = field(default_factory=dict)


# --- the API ------------------------------------------------------------------------------------


def _account_for_jwt(account: str) -> str:
    # Snowflake's key-pair docs: the account identifier, uppercase, with '.' as '-'; no region.
    return account.split(".")[0].upper() if "-" in account else account.upper()


def jwt_token(conn: dict[str, Any], lifetime_s: int = 3540) -> str:
    key_path = Path(conn["private_key_file"]).expanduser()
    key = serialization.load_pem_private_key(key_path.read_bytes(), password=None)
    der = key.public_key().public_bytes(
        serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    fingerprint = "SHA256:" + base64.b64encode(hashlib.sha256(der).digest()).decode()
    qualified = f"{_account_for_jwt(conn['account'])}.{conn['user'].upper()}"
    now = int(time.time())
    payload = {"iss": f"{qualified}.{fingerprint}", "sub": qualified, "iat": now,
               "exp": now + lifetime_s}  # fmt: skip
    return jwt.encode(payload, key, algorithm="RS256")


def base_url(conn: dict[str, Any]) -> str:
    host = conn.get("host") or f"{conn['account'].lower().replace('_', '-')}.snowflakecomputing.com"
    return f"https://{host}"


class Cortex:
    def __init__(self, connection: str = config.CORTEX_CONNECTION) -> None:
        self.conn_settings = settings(connection)
        self.connection = connection
        self._token: tuple[str, float] | None = None
        self._con = None

    def token(self) -> str:
        if self._token is None or self._token[1] < time.time() + 60:
            self._token = (jwt_token(self.conn_settings), time.time() + 3540)
        return self._token[0]

    def message(self, question: str) -> dict[str, Any]:
        r = requests.post(
            f"{base_url(self.conn_settings)}/api/v2/cortex/analyst/message",
            headers={
                "Authorization": f"Bearer {self.token()}",
                "X-Snowflake-Authorization-Token-Type": "KEYPAIR_JWT",
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
            json={
                "messages": [{"role": "user", "content": [{"type": "text", "text": question}]}],
                "semantic_view": config.SEMANTIC_VIEW,
                "stream": False,
            },
            timeout=HTTP_TIMEOUT_S,
        )
        if r.status_code != 200:
            raise CortexError(f"HTTP {r.status_code}: {r.text[:300]}")
        return r.json()

    def con(self):
        if self._con is None:
            self._con = connect(
                self.connection, role=config.ANALYST_ROLE, warehouse=config.WAREHOUSE
            )
        return self._con

    def run_sql(self, sql: str) -> dict[str, Any]:
        started = time.monotonic()
        with self.con().cursor() as cur:
            try:
                cur.execute(sql)
            except SnowflakeError as e:  # recorded: a failed query is a wrong answer, not an error
                return {"sql": sql, "failed": str(e).strip().splitlines()[0][:300],
                        "elapsed_ms": int(1000 * (time.monotonic() - started))}  # fmt: skip
            rows = cur.fetchmany(RESULT_ROWS + 1)
            return {
                "sql": sql,
                "sf_query_id": cur.sfqid,
                "columns": [d[0] for d in cur.description],
                "rows": [list(r) for r in rows[:RESULT_ROWS]],
                "truncated": len(rows) > RESULT_ROWS,
                "elapsed_ms": int(1000 * (time.monotonic() - started)),
            }


# --- reading an answer from a result -----------------------------------------------------------


def _numeric(v: Any) -> bool:
    return isinstance(v, int | float | Decimal) and not isinstance(v, bool)


def _fmt_number(v: Any) -> str:
    return format(Decimal(str(v)), "f") if isinstance(v, float) else str(v)


_DATE_TEXT = re.compile(r"^\d{4}-\d{2}(-\d{2})?")


def _first_date(row: list[Any]) -> str | None:
    for v in row:
        if isinstance(v, dt.datetime | dt.date):
            return v.isoformat()[:10]
        if isinstance(v, str) and _DATE_TEXT.match(v):
            return v
    return None


def read_answer(kind: str, rows: list[list[Any]]) -> tuple[str | None, str]:
    """(the ANSWER line's value or None, why not)."""
    if kind in ("count", "money", "rate", "date", "month"):
        if len(rows) != 1:
            return None, f"{len(rows)} rows where one answer was asked for"
        row = rows[0]
        if kind in ("date", "month"):
            d = _first_date(row)
            if d is None:
                return None, "no date in the result"
            return (d[:10] if kind == "date" else d[:7]), ""
        nums = [v for v in row if _numeric(v)]
        if not nums:
            return None, "no number in the result"
        return _fmt_number(nums[-1]), ""
    if kind == "list":
        items = []
        for row in rows:
            texts = [v for v in row if isinstance(v, str)]
            if not texts:
                return None, "a row with no text cell"
            items.append(texts[0])
        return (" | ".join(items), "") if items else (None, "no rows")
    if kind == "money_list":
        items = []
        for row in rows:
            nums = [v for v in row if _numeric(v)]
            if not nums:
                return None, "a row with no number"
            items.append(_fmt_number(nums[-1]))
        return (" | ".join(items), "") if items else (None, "no rows")
    return None, f"no reading rule for {kind}"


def _content(response: dict[str, Any]) -> tuple[str, str | None, list[str]]:
    text, sql, suggestions = [], None, []
    for c in response.get("message", {}).get("content", []):
        if c.get("type") == "text":
            text.append(c.get("text", ""))
        elif c.get("type") == "sql" and sql is None:
            sql = c.get("statement")
        elif c.get("type") in ("suggestions", "suggestion"):
            suggestions += c.get("suggestions", [])
    return "\n".join(t for t in text if t), sql, suggestions


def ask(question: str, cortex: Cortex, kind: str, log_dir: Path | None = None) -> CortexAnswer:
    started = time.monotonic()
    usage = CortexUsage()
    response = cortex.message(question)  # raises CortexError: not billed, recorded as an error
    usage.messages = usage.requests = 1
    text, sql, suggestions = _content(response)
    models = (response.get("response_metadata") or {}).get("model_names") or []
    parts = [text or "(no text)"]
    if suggestions:
        parts.append("Suggested questions:\n" + "\n".join(f"- {s}" for s in suggestions))
    queries: list[dict[str, Any]] = []
    answer_line = None
    if sql:
        result = cortex.run_sql(sql)
        queries.append(result)
        usage.warehouse_s = result["elapsed_ms"] / 1000
        parts.append(f"SQL:\n{sql}")
        if "failed" in result:
            parts.append(f"The query failed: {result['failed']}")
        else:
            shown = result["rows"][:REPLY_ROWS]
            parts.append(
                "Result (" + ", ".join(result["columns"]) + "):\n"
                + "\n".join(" | ".join(str(v) for v in r) for r in shown)
            )  # fmt: skip
            if kind != "rubric":
                value, why = read_answer(kind, result["rows"])
                answer_line = f"ANSWER: {value}" if value is not None else None
                if why:
                    parts.append(f"(No answer read from the result: {why}.)")
    if models:
        parts.append(f"(Cortex Analyst models: {', '.join(models)})")
    if answer_line:
        parts.append(answer_line)
    if log_dir is not None:
        log_dir.mkdir(parents=True, exist_ok=True)
        (log_dir / f"{int(time.time() * 1000)}.json").write_text(
            json.dumps({"question": question, "response": response, "queries": queries},
                       default=str, indent=1)
        )  # fmt: skip
    return CortexAnswer(
        question=question,
        text="\n\n".join(parts),
        stop_reason="sql" if sql else "text",
        usage=usage,
        queries=queries,
        elapsed_s=time.monotonic() - started,
        raw={"models": models, "request_id": response.get("request_id")},
    )
