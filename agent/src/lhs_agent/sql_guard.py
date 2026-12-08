"""run_query's statement check (D4): one SELECT, or WITH ... SELECT, and a row limit.

Defence in depth, not the boundary: lhs-agent has no write permission anywhere, so a statement
that slipped past this check would still fail in IAM (D5's proof shows both). The check works on
tokens, so keywords inside string literals, quoted identifiers and comments don't count.
"""

from __future__ import annotations

import re
from dataclasses import dataclass


class GuardError(ValueError):
    """The statement is not one the agent may run; the message says why."""


# Statements and clauses that change data, the catalog or session state, or write files.
FORBIDDEN = {
    "ALTER", "ANALYZE", "CALL", "COMMENT", "COMMIT", "CREATE", "DEALLOCATE", "DELETE",
    "DESCRIBE", "DROP", "EXECUTE", "EXPLAIN", "GRANT", "INSERT", "MERGE", "MSCK", "OPTIMIZE",
    "PREPARE", "REFRESH", "REPAIR", "RESET", "REVOKE", "ROLLBACK", "SET", "SHOW", "START",
    "TRUNCATE", "UNLOAD", "UPDATE", "USE", "VACUUM",
}  # fmt: skip


@dataclass
class Token:
    kind: str  # word, number, string, ident, punct
    text: str
    start: int
    end: int
    depth: int  # parenthesis depth


_WORD = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_NUMBER = re.compile(r"\d+(\.\d+)?([eE][+-]?\d+)?")


def _strip_comments(sql: str) -> str:
    """Replaces comments with a space, leaving literals and quoted identifiers intact."""
    out, i, n = [], 0, len(sql)
    while i < n:
        c = sql[i]
        if c in "'\"":
            j = i + 1
            while j < n:
                if sql[j] == c:
                    if j + 1 < n and sql[j + 1] == c:  # doubled quote: an escaped quote
                        j += 2
                        continue
                    break
                j += 1
            if j >= n:
                raise GuardError("unterminated quoted text")
            out.append(sql[i : j + 1])
            i = j + 1
        elif sql.startswith("--", i):
            j = sql.find("\n", i)
            i = n if j < 0 else j
            out.append(" ")
        elif sql.startswith("/*", i):
            j = sql.find("*/", i + 2)
            if j < 0:
                raise GuardError("unterminated comment")
            i = j + 2
            out.append(" ")
        else:
            out.append(c)
            i += 1
    return "".join(out)


def _tokens(sql: str) -> list[Token]:
    toks, i, depth, n = [], 0, 0, len(sql)
    while i < n:
        c = sql[i]
        if c.isspace():
            i += 1
            continue
        if c in "'\"":
            j = i + 1
            while not (sql[j] == c and not sql.startswith(c * 2, j)):
                j += 2 if sql.startswith(c * 2, j) else 1
            toks.append(Token("string" if c == "'" else "ident", sql[i : j + 1], i, j + 1, depth))
            i = j + 1
            continue
        if m := _WORD.match(sql, i):
            toks.append(Token("word", m.group().upper(), i, m.end(), depth))
            i = m.end()
            continue
        if m := _NUMBER.match(sql, i):
            toks.append(Token("number", m.group(), i, m.end(), depth))
            i = m.end()
            continue
        if c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
            if depth < 0:
                raise GuardError("unbalanced parentheses")
        toks.append(Token("punct", c, i, i + 1, depth))
        i += 1
    if depth != 0:
        raise GuardError("unbalanced parentheses")
    return toks


def check_and_limit(sql: str, limit: int) -> str:
    """Returns the statement to run: comments removed, one trailing `;` dropped, and a LIMIT of
    at most `limit` rows. Raises GuardError if it isn't a single read-only query."""
    text = _strip_comments(sql).strip()
    text = text[:-1].rstrip() if text.endswith(";") else text
    if not text:
        raise GuardError("empty statement")
    toks = _tokens(text)
    if any(t.kind == "punct" and t.text == ";" for t in toks):
        raise GuardError("only one statement is allowed")
    if toks[0].kind != "word" or toks[0].text not in ("SELECT", "WITH"):
        raise GuardError("only a SELECT (or WITH ... SELECT) query is allowed")
    bad = sorted({t.text for t in toks if t.kind == "word" and t.text in FORBIDDEN})
    if bad:
        raise GuardError(f"not allowed in a read-only query: {', '.join(bad)}")

    top = [t for t in toks if t.depth == 0]
    if len(top) >= 2 and top[-2].text == "LIMIT":
        last = top[-1]
        if last.kind == "word" and last.text == "ALL":
            return f"{text[: last.start]}{limit}"
        if last.kind == "number" and last.text.isdigit():
            return f"{text[: last.start]}{min(int(last.text), limit)}"
        raise GuardError("LIMIT must be a whole number")
    if any(t.kind == "word" and t.text in ("OFFSET", "FETCH") for t in top):
        # Wrapping keeps the order: the inner query's own OFFSET/FETCH bounds it.
        return f"SELECT * FROM (\n{text}\n) AS limited LIMIT {limit}"
    return f"{text}\nLIMIT {limit}"
