-- =====================================================================
-- 00_setup.sql : one-time account setup. Run as ACCOUNTADMIN in a worksheet.
-- Replace <PUBLIC_KEY> with the output of: bash scripts/gen-snowflake-key.sh
-- =====================================================================
USE ROLE ACCOUNTADMIN;

-- Small warehouse that sleeps after 60 s idle (only the MERGE / SCD2 steps use it;
-- the Kafka connector's streaming ingest does not need a warehouse).
-- WAREHOUSE_TYPE is explicit: some accounts default new warehouses to ADAPTIVE,
-- which ignores WAREHOUSE_SIZE and AUTO_SUSPEND.
CREATE WAREHOUSE IF NOT EXISTS CDC_WH
  WAREHOUSE_TYPE = 'STANDARD'
  WAREHOUSE_SIZE = XSMALL
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE;

CREATE ROLE IF NOT EXISTS CDC_ROLE;
GRANT ROLE CDC_ROLE TO ROLE SYSADMIN;

-- Let you (the person running this) use the role too.
-- Quoted so a lowercase user name keeps its case (IDENTIFIER would uppercase it).
SET my_user = '"' || CURRENT_USER() || '"';
GRANT ROLE CDC_ROLE TO USER IDENTIFIER($my_user);

CREATE DATABASE IF NOT EXISTS CDC_DB;
-- CDC_ROLE owns the database, so it directly holds every privilege the
-- connector needs on the schemas/tables/pipes it creates.
GRANT OWNERSHIP ON DATABASE CDC_DB TO ROLE CDC_ROLE COPY CURRENT GRANTS;

GRANT USAGE, OPERATE ON WAREHOUSE CDC_WH TO ROLE CDC_ROLE;
GRANT EXECUTE TASK ON ACCOUNT TO ROLE CDC_ROLE;

-- Service user for the Kafka connector: key-pair login only, no password.
CREATE USER IF NOT EXISTS CDC_CONNECTOR
  TYPE = SERVICE
  DEFAULT_ROLE = CDC_ROLE
  DEFAULT_WAREHOUSE = CDC_WH
  RSA_PUBLIC_KEY = '<PUBLIC_KEY>';
GRANT ROLE CDC_ROLE TO USER CDC_CONNECTOR;

-- If you regenerate the key later:
-- ALTER USER CDC_CONNECTOR SET RSA_PUBLIC_KEY = '<NEW_PUBLIC_KEY>';

-- Schemas, created as CDC_ROLE so it owns them.
USE ROLE CDC_ROLE;
USE DATABASE CDC_DB;
CREATE SCHEMA IF NOT EXISTS RAW;
CREATE SCHEMA IF NOT EXISTS STAGING;
CREATE SCHEMA IF NOT EXISTS HISTORY;

-- Your account URL for SNOWFLAKE_URL in .env:
SELECT 'https://' || CURRENT_ORGANIZATION_NAME() || '-' || CURRENT_ACCOUNT_NAME()
       || '.snowflakecomputing.com' AS snowflake_url;
