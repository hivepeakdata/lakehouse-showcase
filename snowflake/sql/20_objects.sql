-- Phase 4 slice 5 (ADR 0047), step 2 of 2, after the apply that creates lhs-snowflake: the
-- catalog-linked database over lhs_gold, read-only, the warehouse, the database the semantic view
-- lives in, and a least-privilege role and service user for Cortex Analyst and the harness.
-- Run by `sf setup objects` as ACCOUNTADMIN. Idempotent.

USE ROLE ACCOUNTADMIN;

-- X-Small (1 credit an hour), suspended after a minute idle (the trial page's advice).
-- On the 2026-12-09 trial Snowflake created it as an ADAPTIVE warehouse instead (billed per
-- query, no size, no auto-suspend; docs/cost.md 3c, "Correction"). Left as written: a rebuilt
-- account gets whatever Snowflake makes of it, and SHOW WAREHOUSES says which.
CREATE WAREHOUSE IF NOT EXISTS LHS_WH
  WAREHOUSE_SIZE = XSMALL AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE;

-- Snowflake finds lhs_gold's tables itself and follows each daily rebuild. lhs_gold only, and no
-- writes (IAM refuses them anyway: lhs-snowflake has no Glue or S3 write).
CREATE DATABASE IF NOT EXISTS LHS
  LINKED_CATALOG = (
    CATALOG = 'LHS_GLUE'
    ALLOWED_NAMESPACES = ('lhs_gold')
    ALLOWED_WRITE_OPERATIONS = NONE
    SYNC_INTERVAL_SECONDS = ${sync_interval_seconds}
  )
  EXTERNAL_VOLUME = 'LHS_GOLD_VOLUME'
  -- Glue keeps names lowercase; CASE_INSENSITIVE (the default, stated) lets SQL name them unquoted.
  CATALOG_CASE_SENSITIVITY = CASE_INSENSITIVE;

CREATE DATABASE IF NOT EXISTS LHS_SEMANTIC;
CREATE SCHEMA IF NOT EXISTS LHS_SEMANTIC.CORTEX;

-- LHS_ANALYST reads gold and the semantic view, uses the warehouse and Cortex Analyst only.
CREATE ROLE IF NOT EXISTS LHS_ANALYST;
GRANT USAGE ON WAREHOUSE LHS_WH TO ROLE LHS_ANALYST;
GRANT USAGE ON DATABASE LHS TO ROLE LHS_ANALYST;
GRANT USAGE ON ALL SCHEMAS IN DATABASE LHS TO ROLE LHS_ANALYST;
GRANT SELECT ON ALL ICEBERG TABLES IN DATABASE LHS TO ROLE LHS_ANALYST;
GRANT SELECT ON FUTURE ICEBERG TABLES IN DATABASE LHS TO ROLE LHS_ANALYST;
GRANT USAGE ON DATABASE LHS_SEMANTIC TO ROLE LHS_ANALYST;
GRANT USAGE ON SCHEMA LHS_SEMANTIC.CORTEX TO ROLE LHS_ANALYST;
GRANT SELECT ON FUTURE SEMANTIC VIEWS IN SCHEMA LHS_SEMANTIC.CORTEX TO ROLE LHS_ANALYST;
GRANT DATABASE ROLE SNOWFLAKE.CORTEX_ANALYST_USER TO ROLE LHS_ANALYST;
GRANT ROLE LHS_ANALYST TO ROLE ACCOUNTADMIN;

-- The harness's identity: a service user (no password, key pair only) whose default role is
-- LHS_ANALYST, since the Cortex Analyst API runs as the caller's default role.
CREATE USER IF NOT EXISTS LHS_CORTEX
  TYPE = SERVICE DEFAULT_ROLE = LHS_ANALYST DEFAULT_WAREHOUSE = LHS_WH
  COMMENT = 'lhs-snowflake showcase: Cortex Analyst evaluation (phase 4 slice 5)';
ALTER USER LHS_CORTEX SET RSA_PUBLIC_KEY = '${cortex_public_key}';
GRANT ROLE LHS_ANALYST TO USER LHS_CORTEX;
