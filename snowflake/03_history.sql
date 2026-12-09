-- =====================================================================
-- 03_history.sql : SCD Type 2 history - one row per version of each customer.
-- Worked example for CUSTOMERS. ORDERS is left as an exercise.
-- =====================================================================
USE ROLE CDC_ROLE;
USE WAREHOUSE CDC_WH;
USE DATABASE CDC_DB;

CREATE TABLE IF NOT EXISTS HISTORY.CUSTOMERS_SCD2 (
    ID          NUMBER,
    FIRST_NAME  STRING,
    LAST_NAME   STRING,
    EMAIL       STRING,
    CITY        STRING,
    IS_DELETED  BOOLEAN,        -- TRUE for the version that records a delete
    VALID_FROM  TIMESTAMP_TZ,   -- commit time of the change in Postgres
    VALID_TO    TIMESTAMP_TZ,   -- NULL while this is the current version
    IS_CURRENT  BOOLEAN,
    CDC_OP      STRING,
    CDC_LSN     NUMBER
);

-- History gets its own stream, separate from staging's.
CREATE STREAM IF NOT EXISTS RAW.CUSTOMERS_RAW_HIST_STREAM
  ON TABLE RAW.CUSTOMERS_RAW APPEND_ONLY = TRUE
  SHOW_INITIAL_ROWS = TRUE;  -- first read also returns rows already in RAW

-- Work table holding one batch of events while we apply it.
CREATE TRANSIENT TABLE IF NOT EXISTS HISTORY.CUSTOMERS_BATCH (
    ID NUMBER, OP STRING, ROW_DATA VARIANT, LSN NUMBER, EVENT_TS TIMESTAMP_TZ
);

CREATE OR REPLACE PROCEDURE HISTORY.APPLY_CUSTOMERS_SCD2()
RETURNS STRING
LANGUAGE SQL
AS
$$
DECLARE
    n INTEGER;
BEGIN
    BEGIN TRANSACTION;

    -- 1. Read the new events once (this consumes the stream when we COMMIT).
    DELETE FROM HISTORY.CUSTOMERS_BATCH;
    INSERT INTO HISTORY.CUSTOMERS_BATCH
    SELECT
        COALESCE(RECORD_CONTENT:after:id, RECORD_CONTENT:before:id)::NUMBER,
        RECORD_CONTENT:op::STRING,
        IFF(RECORD_CONTENT:op::STRING = 'd', RECORD_CONTENT:before, RECORD_CONTENT:after),
        RECORD_CONTENT:source:lsn::NUMBER,
        TO_TIMESTAMP_TZ(RECORD_CONTENT:source:ts_ms::NUMBER, 3)
    FROM RAW.CUSTOMERS_RAW_HIST_STREAM;

    n := (SELECT COUNT(*) FROM HISTORY.CUSTOMERS_BATCH);

    -- 2. Close the current version of every id that changed in this batch.
    UPDATE HISTORY.CUSTOMERS_SCD2 h
    SET VALID_TO = b.FIRST_TS, IS_CURRENT = FALSE
    FROM (SELECT ID, MIN(EVENT_TS) AS FIRST_TS FROM HISTORY.CUSTOMERS_BATCH GROUP BY ID) b
    WHERE h.ID = b.ID AND h.IS_CURRENT;

    -- 3. Insert every event as a version. Within the batch, each version ends
    --    where the next one for the same id begins (LEAD over LSN order).
    INSERT INTO HISTORY.CUSTOMERS_SCD2
    SELECT
        ID,
        ROW_DATA:first_name::STRING,
        ROW_DATA:last_name::STRING,
        ROW_DATA:email::STRING,
        ROW_DATA:city::STRING,
        OP = 'd',
        EVENT_TS,
        LEAD(EVENT_TS) OVER (PARTITION BY ID ORDER BY LSN),
        LEAD(EVENT_TS) OVER (PARTITION BY ID ORDER BY LSN) IS NULL,
        OP,
        LSN
    FROM HISTORY.CUSTOMERS_BATCH;

    COMMIT;
    RETURN n || ' events applied';
END;
$$;

-- Run by hand:
-- CALL HISTORY.APPLY_CUSTOMERS_SCD2();

-- Or on a schedule (created SUSPENDED to save credits):
CREATE OR REPLACE TASK HISTORY.APPLY_CUSTOMERS_SCD2_TASK
  WAREHOUSE = CDC_WH
  SCHEDULE = '1 MINUTE'
  WHEN SYSTEM$STREAM_HAS_DATA('RAW.CUSTOMERS_RAW_HIST_STREAM')
AS
  CALL HISTORY.APPLY_CUSTOMERS_SCD2();

-- ALTER TASK HISTORY.APPLY_CUSTOMERS_SCD2_TASK RESUME;
-- ALTER TASK HISTORY.APPLY_CUSTOMERS_SCD2_TASK SUSPEND;

-- Try:
-- Full history of one customer:
--   SELECT * FROM HISTORY.CUSTOMERS_SCD2 WHERE ID = 1 ORDER BY VALID_FROM;
-- What did the table look like at a point in time?
--   SELECT * FROM HISTORY.CUSTOMERS_SCD2
--   WHERE '2026-12-09 10:00:00 +0000'::TIMESTAMP_TZ >= VALID_FROM
--     AND ('2026-12-09 10:00:00 +0000'::TIMESTAMP_TZ < VALID_TO OR VALID_TO IS NULL)
--     AND NOT IS_DELETED;
