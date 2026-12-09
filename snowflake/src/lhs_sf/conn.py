"""Snowflake connections from ~/.snowflake/connections.toml (key pair, nothing in the repo)."""

from __future__ import annotations

import tomllib
from typing import Any

import snowflake.connector

from lhs_sf import config


def settings(name: str) -> dict[str, Any]:
    if not config.CONNECTIONS_TOML.exists():
        raise SystemExit(f"{config.CONNECTIONS_TOML} not found: see snowflake/README.md")
    conns = tomllib.loads(config.CONNECTIONS_TOML.read_text())
    if name not in conns:
        raise SystemExit(f"no [{name}] connection in {config.CONNECTIONS_TOML}")
    return conns[name]


def connect(name: str = config.OWNER_CONNECTION, **kwargs: Any):
    return snowflake.connector.connect(connection_name=name, **kwargs)


def query(con, sql: str) -> list[tuple]:
    with con.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall()
