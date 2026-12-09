-- =====================================================================
-- 02_staging.sql : current state of each source row (upserts + deletes).
-- Worked example for CUSTOMERS. ORDERS is left as an exercise: same pattern.
-- =====================================================================
USE ROLE CDC_ROLE;
USE WAREHOUSE CDC_WH;
USE DATABASE CDC_DB;

CREATE TABLE IF NOT EXISTS STAGING.CUSTOMERS (
    ID              NUMBER PRIMARY KEY,
    FIRST_NAME      STRING,
    LAST_NAME       STRING,
    EMAIL           STRING,
    CITY            STRING,
    UPDATED_AT      TIMESTAMP_TZ,
    _CDC_OP         STRING,
    _CDC_LSN        NUMBER,
    _CDC_APPLIED_AT TIMESTAMP_TZ
);

-- A stream remembers which RAW rows this consumer has already processed.
-- Each consumer (staging here, history in 03) needs its OWN stream.
CREATE STREAM IF NOT EXISTS RAW.CUSTOMERS_RAW_STG_STREAM
  ON TABLE RAW.CUSTOMERS_RAW APPEND_ONLY = TRUE
  SHOW_INITIAL_ROWS = TRUE;  -- first read also returns rows already in RAW

-- Apply new events. Only the LATEST event per id matters for current state.
-- Running this MERGE consumes the stream (its offset moves forward).
MERGE INTO STAGING.CUSTOMERS t
USING (
    SELECT
        COALESCE(RECORD_CONTENT:after:id, RECORD_CONTENT:before:id)::NUMBER AS ID,
        RECORD_CONTENT:op::STRING          AS OP,
        RECORD_CONTENT:after               AS A,
        RECORD_CONTENT:source:lsn::NUMBER  AS LSN
    FROM RAW.CUSTOMERS_RAW_STG_STREAM
    QUALIFY ROW_NUMBER() OVER (PARTITION BY ID ORDER BY LSN DESC) = 1
) s
ON t.ID = s.ID
WHEN MATCHED AND s.OP = 'd' THEN DELETE
WHEN MATCHED THEN UPDATE SET
    FIRST_NAME      = s.A:first_name::STRING,
    LAST_NAME       = s.A:last_name::STRING,
    EMAIL           = s.A:email::STRING,
    CITY            = s.A:city::STRING,
    UPDATED_AT      = TRY_TO_TIMESTAMP_TZ(s.A:updated_at::STRING),
    _CDC_OP         = s.OP,
    _CDC_LSN        = s.LSN,
    _CDC_APPLIED_AT = CURRENT_TIMESTAMP()
WHEN NOT MATCHED AND s.OP <> 'd' THEN INSERT
    (ID, FIRST_NAME, LAST_NAME, EMAIL, CITY, UPDATED_AT, _CDC_OP, _CDC_LSN, _CDC_APPLIED_AT)
VALUES
    (s.ID, s.A:first_name::STRING, s.A:last_name::STRING, s.A:email::STRING, s.A:city::STRING,
     TRY_TO_TIMESTAMP_TZ(s.A:updated_at::STRING), s.OP, s.LSN, CURRENT_TIMESTAMP());

-- ---------------------------------------------------------------------
-- Automate it (optional). The task checks every minute but only wakes the
-- warehouse when the stream has data. It is created SUSPENDED to save credits.
-- ---------------------------------------------------------------------
CREATE OR REPLACE TASK STAGING.MERGE_CUSTOMERS_TASK
  WAREHOUSE = CDC_WH
  SCHEDULE = '1 MINUTE'
  WHEN SYSTEM$STREAM_HAS_DATA('RAW.CUSTOMERS_RAW_STG_STREAM')
AS
MERGE INTO STAGING.CUSTOMERS t
USING (
    SELECT
        COALESCE(RECORD_CONTENT:after:id, RECORD_CONTENT:before:id)::NUMBER AS ID,
        RECORD_CONTENT:op::STRING          AS OP,
        RECORD_CONTENT:after               AS A,
        RECORD_CONTENT:source:lsn::NUMBER  AS LSN
    FROM RAW.CUSTOMERS_RAW_STG_STREAM
    QUALIFY ROW_NUMBER() OVER (PARTITION BY ID ORDER BY LSN DESC) = 1
) s
ON t.ID = s.ID
WHEN MATCHED AND s.OP = 'd' THEN DELETE
WHEN MATCHED THEN UPDATE SET
    FIRST_NAME = s.A:first_name::STRING, LAST_NAME = s.A:last_name::STRING,
    EMAIL = s.A:email::STRING, CITY = s.A:city::STRING,
    UPDATED_AT = TRY_TO_TIMESTAMP_TZ(s.A:updated_at::STRING),
    _CDC_OP = s.OP, _CDC_LSN = s.LSN, _CDC_APPLIED_AT = CURRENT_TIMESTAMP()
WHEN NOT MATCHED AND s.OP <> 'd' THEN INSERT
    (ID, FIRST_NAME, LAST_NAME, EMAIL, CITY, UPDATED_AT, _CDC_OP, _CDC_LSN, _CDC_APPLIED_AT)
VALUES
    (s.ID, s.A:first_name::STRING, s.A:last_name::STRING, s.A:email::STRING, s.A:city::STRING,
     TRY_TO_TIMESTAMP_TZ(s.A:updated_at::STRING), s.OP, s.LSN, CURRENT_TIMESTAMP());

-- ALTER TASK STAGING.MERGE_CUSTOMERS_TASK RESUME;    -- start
-- ALTER TASK STAGING.MERGE_CUSTOMERS_TASK SUSPEND;   -- stop when you finish for the day

-- Check: compare with Postgres  ->  SELECT * FROM STAGING.CUSTOMERS ORDER BY ID;
