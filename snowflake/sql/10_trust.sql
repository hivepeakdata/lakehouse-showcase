-- Phase 4 slice 5 (ADR 0047), step 1 of 2: the two objects that hold Snowflake's side of the
-- trust with lhs-snowflake. Run by `sf setup trust` as ACCOUNTADMIN; it then prints Snowflake's
-- IAM user ARN(s) and both external IDs for the owner's terraform.tfvars (snowflake_trust).
--
-- Both objects carry the same external ID, ours (${volume_external_id}, fixed per Snowflake
-- account), so recreating either keeps lhs-snowflake's trust valid. Snowflake would otherwise
-- generate a new one for the integration on every create or replace.

USE ROLE ACCOUNTADMIN;

-- Cortex's Claude models are cross-region only in the US (D8 verify item 3): keep the routing
-- inside AWS's US regions, the same boundary as the Bedrock agent's US profile.
ALTER ACCOUNT SET CORTEX_ENABLED_CROSS_REGION = 'AWS_US';

-- Gold's files, read-only. The base URL is gold's prefix: Snowflake can't name a file outside it.
CREATE EXTERNAL VOLUME IF NOT EXISTS LHS_GOLD_VOLUME
  STORAGE_LOCATIONS = ((
    NAME = 'lhs-gold'
    STORAGE_PROVIDER = 'S3'
    STORAGE_BASE_URL = 's3://${bucket}/warehouse/lhs_gold/'
    STORAGE_AWS_ROLE_ARN = '${role_arn}'
    STORAGE_AWS_EXTERNAL_ID = '${volume_external_id}'
  ))
  ALLOW_WRITES = FALSE;

-- The Glue Iceberg REST catalog, as every engine reads it (ADR 0026), signed as lhs-snowflake.
CREATE CATALOG INTEGRATION IF NOT EXISTS LHS_GLUE
  CATALOG_SOURCE = ICEBERG_REST
  TABLE_FORMAT = ICEBERG
  CATALOG_NAMESPACE = 'lhs_gold'
  REST_CONFIG = (
    CATALOG_URI = 'https://glue.${region}.amazonaws.com/iceberg'
    CATALOG_API_TYPE = AWS_GLUE
    CATALOG_NAME = '${aws_account_id}'
  )
  REST_AUTHENTICATION = (
    TYPE = SIGV4
    SIGV4_IAM_ROLE = '${role_arn}'
    SIGV4_SIGNING_REGION = '${region}'
    SIGV4_EXTERNAL_ID = '${volume_external_id}'
  )
  ENABLED = TRUE;
