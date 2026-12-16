-- Phase 5 slice 2 (ADR 0050): Snowpipe loads the Cloud Storage subscription's Avro files into a
-- native table, LHS_GCP.RAW.TRANSACTIONS. Run by `sf setup` as ACCOUNTADMIN, in two steps around
-- one apply of terraform/gcp, because CREATE PIPE fails until Snowflake's service accounts hold
-- their grants (S1):
--
--   sf setup gcp-trust   step 1: the two integrations; prints their Google service accounts
--                        for terraform/gcp/terraform.tfvars (snowflake_gcs), then plan and apply
--   sf setup gcp         step 2: database, file formats, stage, table, pipe, the check's role
--
-- The table's columns and the pipe's SELECT are generated from the Avro contract
-- (contracts/kafka/lhs.transactions.v2.avsc) by lhs_sf.gcp, never written out here: the same
-- file Pub/Sub checks messages against and BigQuery's table is derived from. Everything is
-- IF NOT EXISTS: CREATE OR REPLACE PIPE would drop the pipe's load history, and Snowpipe would
-- load every file still in the bucket a second time. A contract change is a migration
-- (ALTER TABLE ADD COLUMN, then a new pipe), done deliberately, not by re-running this file.

-- @step trust
USE ROLE ACCOUNTADMIN;

-- Snowflake reads the bucket as a Google service account of its own (DESC shows it); our grant
-- on the bucket is the whole trust, with no key on either side (ADR 0049). Only the prefix the
-- Cloud Storage subscription writes to.
CREATE STORAGE INTEGRATION IF NOT EXISTS LHS_GCS
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'GCS'
  ENABLED = TRUE
  STORAGE_ALLOWED_LOCATIONS = ('gcs://${bucket}/${prefix}')
  COMMENT = 'lakehouse-showcase phase 5: Pub/Sub Avro files (ADR 0050)';

-- Auto-ingest: Snowflake pulls Cloud Storage's OBJECT_FINALIZE notifications from one pull
-- subscription, as a second Google service account of its own.
CREATE NOTIFICATION INTEGRATION IF NOT EXISTS LHS_GCS_NOTIFY
  TYPE = QUEUE
  NOTIFICATION_PROVIDER = GCP_PUBSUB
  ENABLED = TRUE
  GCP_PUBSUB_SUBSCRIPTION_NAME = '${notify_subscription}'
  COMMENT = 'lakehouse-showcase phase 5: new Avro files in the bucket (ADR 0050)';

-- @step objects
USE ROLE ACCOUNTADMIN;

CREATE DATABASE IF NOT EXISTS LHS_GCP
  COMMENT = 'lakehouse-showcase phase 5: transactions loaded from Pub/Sub by Snowpipe, raw (D5)';
CREATE SCHEMA IF NOT EXISTS LHS_GCP.RAW;

-- Avro's logical types as Snowflake types: decimal to NUMBER, timestamp-micros to TIMESTAMP,
-- date to DATE. Without it decimals arrive as bytes and timestamps as longs.
CREATE FILE FORMAT IF NOT EXISTS LHS_GCP.RAW.AVRO
  TYPE = AVRO USE_LOGICAL_TYPE = TRUE;

-- The same files with no conversion, for gcp check to read a file the pipe refused: a value
-- that can't convert (the point of the refusal) can't stop the check from reading its day.
CREATE FILE FORMAT IF NOT EXISTS LHS_GCP.RAW.AVRO_RAW
  TYPE = AVRO USE_LOGICAL_TYPE = FALSE;

CREATE STAGE IF NOT EXISTS LHS_GCP.RAW.PUBSUB_AVRO
  URL = 'gcs://${bucket}/${prefix}'
  STORAGE_INTEGRATION = LHS_GCS
  FILE_FORMAT = LHS_GCP.RAW.AVRO;

-- Raw, like bronze and BigQuery's transactions_raw (D5): the contract's columns as they came,
-- duplicates kept, then what Pub/Sub wrote beside them (write_metadata) and what Snowpipe knows
-- about the file. Timestamps are zone-less UTC at microseconds, as in silver (ADR 0019).
CREATE TABLE IF NOT EXISTS LHS_GCP.RAW.TRANSACTIONS (
${columns},
  message_id VARCHAR COMMENT 'Pub/Sub metadata: at-least-once delivery may repeat it',
  publish_time TIMESTAMP_NTZ(6) COMMENT 'Pub/Sub metadata, UTC',
  attributes OBJECT COMMENT 'Pub/Sub metadata: transaction_id, replay_id, the schema revision',
  subscription_name VARCHAR COMMENT 'Pub/Sub metadata',
  _file VARCHAR COMMENT 'Snowpipe: the file the row came from (METADATA$$FILENAME)',
  _file_row NUMBER COMMENT 'Snowpipe: the row''s place in its file',
  _loaded_at TIMESTAMP_LTZ COMMENT 'Snowpipe: when the load of its file started'
)
COMMENT = 'Landing rows of transactions as published to lhs-transactions, raw (phase 5 D5)';

-- The pipe. ON_ERROR = SKIP_FILE (Snowpipe's default, stated): a file with a row the table
-- can't take loads nothing, and COPY_HISTORY records it, which fails gcp check for the days the
-- file held (ADR 0052). Partial files would make the table disagree with itself.
CREATE PIPE IF NOT EXISTS LHS_GCP.RAW.TRANSACTIONS_PIPE
  AUTO_INGEST = TRUE
  INTEGRATION = 'LHS_GCS_NOTIFY'
  COMMENT = 'lakehouse-showcase phase 5: Avro files from lhs-transactions-gcs (ADR 0050)'
  AS
  COPY INTO LHS_GCP.RAW.TRANSACTIONS (
${insert_columns},
    message_id, publish_time, attributes, subscription_name, _file, _file_row, _loaded_at
  )
  FROM (
    SELECT
${select},
      $$1:message_id::VARCHAR,
      $$1:publish_time::TIMESTAMP_NTZ(6),
      $$1:attributes::OBJECT,
      $$1:subscription_name::VARCHAR,
      METADATA$$FILENAME,
      METADATA$$FILE_ROW_NUMBER,
      METADATA$$START_SCAN_TIME
    FROM @LHS_GCP.RAW.PUBSUB_AVRO
  )
  FILE_FORMAT = (FORMAT_NAME = 'LHS_GCP.RAW.AVRO')
  ON_ERROR = SKIP_FILE;

-- gcp check's role (D6): read the table, the pipe's load history and status, and the stage's
-- files (to find which days a refused file held). No writes, no other database. The owner's
-- user takes it through ACCOUNTADMIN, as LHS_ANALYST is taken; the check turns secondary roles
-- off, so the session holds this role alone.
CREATE ROLE IF NOT EXISTS LHS_GCP_CHECK;
GRANT USAGE ON WAREHOUSE LHS_WH TO ROLE LHS_GCP_CHECK;
GRANT USAGE ON DATABASE LHS_GCP TO ROLE LHS_GCP_CHECK;
GRANT USAGE ON SCHEMA LHS_GCP.RAW TO ROLE LHS_GCP_CHECK;
GRANT SELECT ON TABLE LHS_GCP.RAW.TRANSACTIONS TO ROLE LHS_GCP_CHECK;
GRANT MONITOR ON PIPE LHS_GCP.RAW.TRANSACTIONS_PIPE TO ROLE LHS_GCP_CHECK;
GRANT USAGE ON STAGE LHS_GCP.RAW.PUBSUB_AVRO TO ROLE LHS_GCP_CHECK;
GRANT USAGE ON FILE FORMAT LHS_GCP.RAW.AVRO_RAW TO ROLE LHS_GCP_CHECK;
GRANT ROLE LHS_GCP_CHECK TO ROLE ACCOUNTADMIN;
