"""Names and settings of the Snowflake side, in one place (slice 5, ADR 0047)."""

from __future__ import annotations

import os
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
SQL_DIR = REPO / "snowflake" / "sql"
SEMANTIC_YAML = REPO / "snowflake" / "semantic" / "lhs_gold.yaml"
DBT_TARGET = Path(os.environ.get("LHS_DBT_TARGET", REPO / "dbt" / "target"))

REGION = "us-west-2"  # where gold lives; the Snowflake account itself is in us-east-2 (as built)
ROLE_NAME = "lhs-snowflake"
GOLD_SCHEMA = "lhs_gold"

# Snowflake objects (sql/).
DATABASE = "LHS"  # catalog-linked to lhs_gold
SEMANTIC_VIEW = "LHS_SEMANTIC.CORTEX.LHS_GOLD"
WAREHOUSE = "LHS_WH"
ANALYST_ROLE = "LHS_ANALYST"
SYNC_INTERVAL_SECONDS = 300

# Phase 5 slice 2 (sql/30_gcp.sql, ADR 0050): Snowpipe from the Cloud Storage subscription's files.
# The names match terraform/gcp/storage.tf; the project is the owner's ($LHS_GCP_PROJECT).
CONTRACT_AVSC = REPO / "contracts" / "kafka" / "lhs.transactions.v2.avsc"
GCP_PROJECT = os.environ.get("LHS_GCP_PROJECT", "")
GCS_BUCKET_SUFFIX = "lhs-landing"
GCS_PREFIX = "transactions/"
GCS_NOTIFY_SUBSCRIPTION = "lhs-gcs-notify-snowflake"
GCP_DATABASE = "LHS_GCP"
GCP_CHECK_ROLE = "LHS_GCP_CHECK"

# Credentials: connections in ~/.snowflake/connections.toml, outside the repo, each a key pair
# whose private key stays under ~/.snowflake/. `lhs` is the owner's user (ACCOUNTADMIN, set-up and
# proofs); `lhs_cortex` is the LHS_CORTEX service user (LHS_ANALYST, the harness).
CONNECTIONS_TOML = Path.home() / ".snowflake" / "connections.toml"
OWNER_CONNECTION = os.environ.get("LHS_SF_CONNECTION", "lhs")
CORTEX_CONNECTION = os.environ.get("LHS_SF_CORTEX_CONNECTION", "lhs_cortex")
CORTEX_PUBLIC_KEY = Path.home() / ".snowflake" / "lhs_cortex_key.pub"

# Prices (Snowflake Service Consumption Table, effective 2026-12-07): on-demand Enterprise credits
# cost $3.00 in AWS US East 2 (Ohio) and US West (Oregon) (Table 2(a)); Cortex Analyst bills 67
# credits per 1,000 messages through its API, HTTP 200 only (Table 6(d)); an X-Small warehouse
# uses 1 credit an hour, per second after the first minute of each resume. (LHS_WH turned out
# to be adaptive, billed per query, so estimates from this are high: docs/cost.md 3c.)
USD_PER_CREDIT = 3.00
CORTEX_CREDITS_PER_MESSAGE = 67 / 1000
WAREHOUSE_CREDITS_PER_HOUR = 1.0
WAREHOUSE_MIN_SECONDS = 60
