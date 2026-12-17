-- Phase 5 slice 4 (ADR 0055): the freshness function's Snowflake identity. Run by
-- `sf setup freshness --subject <unique id>` as ACCOUNTADMIN, after terraform/gcp created the
-- function's service account (output freshness_trust).
--
-- No key, no password: LHS_FRESHNESS is a SERVICE user that authenticates only by workload
-- identity federation. The function's Snowflake connector fetches a Google ID token for its
-- service account from Cloud Run's metadata server, and Snowflake accepts it because SUBJECT
-- names that service account's numeric unique id (Snowflake's "Workload identity federation",
-- read 2026-12-16). The unique id, not the email: it is never reused by a recreated account.

USE ROLE ACCOUNTADMIN;

-- Read-only on the one table, and the warehouse to read it with. Not LHS_GCP_CHECK: that role
-- also monitors the pipe and reads the stage, which the function doesn't need.
CREATE ROLE IF NOT EXISTS LHS_FRESHNESS
  COMMENT = 'lakehouse-showcase phase 5 slice 4: the freshness function reads RAW.TRANSACTIONS';
GRANT USAGE ON WAREHOUSE LHS_WH TO ROLE LHS_FRESHNESS;
GRANT USAGE ON DATABASE LHS_GCP TO ROLE LHS_FRESHNESS;
GRANT USAGE ON SCHEMA LHS_GCP.RAW TO ROLE LHS_FRESHNESS;
GRANT SELECT ON TABLE LHS_GCP.RAW.TRANSACTIONS TO ROLE LHS_FRESHNESS;
GRANT ROLE LHS_FRESHNESS TO ROLE ACCOUNTADMIN;

CREATE USER IF NOT EXISTS LHS_FRESHNESS
  TYPE = SERVICE
  WORKLOAD_IDENTITY = (TYPE = GCP SUBJECT = '${subject}')
  DEFAULT_ROLE = LHS_FRESHNESS
  DEFAULT_WAREHOUSE = LHS_WH
  COMMENT = 'lakehouse-showcase phase 5 slice 4: the GCP freshness function, workload identity only';
-- Also when the user already exists (a recreated service account has a new unique id).
ALTER USER LHS_FRESHNESS SET WORKLOAD_IDENTITY = (TYPE = GCP SUBJECT = '${subject}');
GRANT ROLE LHS_FRESHNESS TO USER LHS_FRESHNESS;
