"""`sf setup gcp-trust | gcp`: Snowpipe's side of phase 5 slice 2 (ADR 0050), from sql/30_gcp.sql.

The table's columns and the pipe's SELECT are generated here from the Avro contract, the same
`.avsc` that Pub/Sub validates messages against and that terraform/gcp derives BigQuery's table
from (ADR 0051). An Avro type with no entry in SNOWFLAKE_TYPES fails, so a contract change can't
slip through unmapped, as the Terraform side's type map fails the plan.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

from lhs_sf import config, setup

SQL = "30_gcp.sql"
STEP = re.compile(r"^-- @step (\w+)\s*$", re.MULTILINE)

SNOWFLAKE_TYPES = {
    "string": "VARCHAR",
    "long": "BIGINT",
    "int": "INT",
    "boolean": "BOOLEAN",
    "timestamp-micros": "TIMESTAMP_NTZ(6)",  # zone-less UTC, as silver (ADR 0019)
    "date": "DATE",
}


def contract_fields(path: Path = config.CONTRACT_AVSC) -> list[dict[str, Any]]:
    return json.loads(path.read_text())["fields"]


def snowflake_type(avro_type: Any) -> str:
    """The Snowflake type of one Avro field type, `["null", T]` being T, nullable."""
    if isinstance(avro_type, list):
        (inner,) = [t for t in avro_type if t != "null"]
        return snowflake_type(inner)
    if isinstance(avro_type, dict):
        logical = avro_type.get("logicalType")
        if logical == "decimal":
            return f"NUMBER({avro_type['precision']},{avro_type['scale']})"
        key = logical or avro_type["type"]
    else:
        key = avro_type
    if key not in SNOWFLAKE_TYPES:
        raise ValueError(f"no Snowflake type for Avro type {avro_type!r}")
    return SNOWFLAKE_TYPES[key]


def logical_type(avro_type: Any) -> str | None:
    if isinstance(avro_type, list):
        (inner,) = [t for t in avro_type if t != "null"]
        return logical_type(inner)
    return avro_type.get("logicalType") if isinstance(avro_type, dict) else None


def select_expr(name: str, avro_type: Any) -> str:
    """How the pipe reads one field from the file's VARIANT. Snowflake applies Avro's decimal
    logical type itself, but gives timestamp-micros and date as the plain long and int they are
    (checked 2026-12-16, "As built: slice 2"), so those two are converted here. Field names are
    case-sensitive in a VARIANT path: quoted, as the contract has them."""
    path = f'$1:"{name}"'
    logical = logical_type(avro_type)
    if logical == "timestamp-micros":
        return f"TO_TIMESTAMP_NTZ({path}::NUMBER, 6)"
    if logical == "date":
        return f"DATEADD(day, {path}::INT, '1970-01-01'::DATE)"
    return f"{path}::{snowflake_type(avro_type)}"


def bucket(project: str) -> str:
    return f"{project}-{config.GCS_BUCKET_SUFFIX}"  # terraform/gcp/storage.tf


def notify_subscription(project: str) -> str:
    return f"projects/{project}/subscriptions/{config.GCS_NOTIFY_SUBSCRIPTION}"


def values(project: str, path: Path = config.CONTRACT_AVSC) -> dict:
    fields = [(f["name"], snowflake_type(f["type"]), f) for f in contract_fields(path)]
    columns = []
    for name, sf_type, f in fields:
        pii = f.get("lhs.pii")
        comment = f" COMMENT 'pii: {pii}'" if pii else ""
        columns.append(f"  {name} {sf_type}{comment}")
    return {
        "bucket": bucket(project),
        "prefix": config.GCS_PREFIX,
        "notify_subscription": notify_subscription(project),
        "columns": ",\n".join(columns),
        "insert_columns": ",\n".join(f"    {name}" for name, _, _ in fields),
        # (A substituted value isn't parsed again, so its $ is written once.)
        "select": ",\n".join(f"      {select_expr(name, f['type'])}" for name, _, f in fields),
    }


def steps(sql: str) -> dict[str, str]:
    """The file's `-- @step <name>` sections, by name."""
    parts = STEP.split(sql)
    return {parts[i]: parts[i + 1] for i in range(1, len(parts), 2)}


def render_step(step: str, vals: dict[str, Any]) -> list[str]:
    from string import Template

    text = steps((config.SQL_DIR / SQL).read_text())[step]
    return setup.statements(Template(text).substitute(vals))


def run_step(con, step: str, vals: dict[str, Any], log=print) -> None:
    from lhs_sf.conn import query

    for stmt in render_step(step, vals):
        log(f"> {' '.join(stmt.split())[:90]}")
        query(con, stmt)


def service_accounts(con) -> dict[str, str]:
    """Snowflake's two Google service accounts, from DESC of the integrations."""
    storage = setup.describe(con, "STORAGE INTEGRATION", "LHS_GCS")
    notify = setup.describe(con, "NOTIFICATION INTEGRATION", "LHS_GCS_NOTIFY")
    return {
        "storage_service_account": storage["STORAGE_GCP_SERVICE_ACCOUNT"],
        "notification_service_account": notify["GCP_PUBSUB_SERVICE_ACCOUNT"],
    }


def tfvars(accounts: dict[str, str]) -> str:
    return (
        "snowflake_gcs = {\n"
        f"  storage_service_account      = {json.dumps(accounts['storage_service_account'])}\n"
        f"  notification_service_account = "
        f"{json.dumps(accounts['notification_service_account'])}\n"
        "}\n"
    )
