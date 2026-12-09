"""`sf setup trust | objects | values`: Snowflake's objects from sql/, so a new trial account can
be rebuilt from the repo (D8). The trust comes first, then an apply, then the objects:

1. `sf setup trust` creates the external volume and the catalog integration (sql/10_trust.sql) and
   prints what lhs-snowflake's trust needs: Snowflake's IAM user ARN(s) and both external IDs.
2. The owner puts them in terraform/lakehouse/terraform.tfvars as `snowflake_trust`, and applies.
3. `sf setup objects` creates the catalog-linked database, warehouse, role and service user
   (sql/20_objects.sql); `sf semantic` then creates the semantic view.
"""

from __future__ import annotations

import json
import re
from string import Template
from typing import Any

from lhs_sf import config
from lhs_sf.conn import query


def render(name: str, values: dict[str, Any]) -> str:
    return Template((config.SQL_DIR / name).read_text()).substitute(values)


def statements(sql: str) -> list[str]:
    """The file's statements, comments dropped (none of ours has a ';' inside a literal)."""
    body = "\n".join(line for line in sql.splitlines() if not line.lstrip().startswith("--"))
    return [s.strip() for s in body.split(";") if s.strip()]


def run_file(con, name: str, values: dict[str, Any], log=print) -> None:
    for stmt in statements(render(name, values)):
        first = " ".join(stmt.split())[:90]
        log(f"> {first}")
        query(con, stmt)


def volume_external_id(con) -> str:
    """Ours, not Snowflake's: fixed per Snowflake account, so recreating the volume keeps it."""
    (locator,) = query(con, "SELECT CURRENT_ACCOUNT()")[0]
    return f"lhs_snowflake_{locator.lower()}"


def aws_values(aws_account_id: str) -> dict[str, str]:
    return {
        "aws_account_id": aws_account_id,
        "region": config.REGION,
        "bucket": f"lhs-{aws_account_id}-lakehouse",
        "role_arn": f"arn:aws:iam::{aws_account_id}:role/{config.ROLE_NAME}",
    }


def _flatten(prefix: str, value: Any, out: dict[str, str]) -> None:
    if isinstance(value, dict):
        for k, v in value.items():
            _flatten(k, v, out)
    elif isinstance(value, list):
        for v in value:
            _flatten(prefix, v, out)
    elif isinstance(value, str) and value[:1] in "[{":
        try:
            _flatten(prefix, json.loads(value), out)
        except json.JSONDecodeError:
            out[prefix] = value
    elif value is not None:
        out[prefix] = str(value)


def describe(con, kind: str, name: str) -> dict[str, str]:
    """DESCRIBE's properties, with JSON values (the volume's storage location, the integration's
    REST_AUTHENTICATION) flattened into the same dict."""
    out: dict[str, str] = {}
    for row in query(con, f"DESCRIBE {kind} {name}"):
        prop, value = row[0], row[2]
        _flatten(prop, value, out)
    return out


def trust_values(con) -> dict[str, list[str]]:
    props = {**describe(con, "CATALOG INTEGRATION", "LHS_GLUE")}
    volume = describe(con, "EXTERNAL VOLUME", "LHS_GOLD_VOLUME")
    users = sorted(
        {v for k, v in {**props, **volume}.items() if re.search(r"IAM_USER_ARN$", k) and v}
    )
    ids = [v for k, v in props.items() if k.endswith("EXTERNAL_ID") and v]
    ids += [v for k, v in volume.items() if k.endswith("EXTERNAL_ID") and v]
    return {"iam_user_arns": users, "external_ids": sorted(set(ids))}


def tfvars(values: dict[str, list[str]]) -> str:
    users = ", ".join(json.dumps(u) for u in values["iam_user_arns"])
    ids = ", ".join(json.dumps(i) for i in values["external_ids"])
    return f"snowflake_trust = {{\n  iam_user_arns = [{users}]\n  external_ids  = [{ids}]\n}}\n"
