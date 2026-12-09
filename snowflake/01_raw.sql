-- =====================================================================
-- 01_raw.sql : landing tables for the Kafka connector. Run BEFORE starting
-- the snowflake-sink connector, so the streams in 02/03 see every event.
-- =====================================================================
USE ROLE CDC_ROLE;
USE WAREHOUSE CDC_WH;
USE SCHEMA CDC_DB.RAW;

-- With snowflake.enable.schematization = false the connector writes two VARIANT columns:
--   RECORD_METADATA : Kafka topic, partition, offset, key, timestamps
--   RECORD_CONTENT  : the Debezium change event {before, after, source, op, ts_ms}
CREATE TABLE IF NOT EXISTS CUSTOMERS_RAW (RECORD_METADATA VARIANT, RECORD_CONTENT VARIANT);
CREATE TABLE IF NOT EXISTS ORDERS_RAW    (RECORD_METADATA VARIANT, RECORD_CONTENT VARIANT);

-- Readable view of the customer events: the first thing to query once data arrives.
CREATE OR REPLACE VIEW CUSTOMERS_EVENTS AS
SELECT
    RECORD_CONTENT:op::STRING                                   AS op,       -- r=snapshot c=insert u=update d=delete
    COALESCE(RECORD_CONTENT:after:id, RECORD_CONTENT:before:id)::NUMBER AS id,
    RECORD_CONTENT:before                                       AS before_row,
    RECORD_CONTENT:after                                        AS after_row,
    RECORD_CONTENT:source:lsn::NUMBER                           AS lsn,
    TO_TIMESTAMP_TZ(RECORD_CONTENT:source:ts_ms::NUMBER, 3)     AS committed_at,
    RECORD_METADATA:topic::STRING                               AS kafka_topic,
    RECORD_METADATA:offset::NUMBER                              AS kafka_offset
FROM CUSTOMERS_RAW;

-- Try:
-- SELECT op, COUNT(*) FROM CUSTOMERS_EVENTS GROUP BY op;
-- SELECT * FROM CUSTOMERS_EVENTS ORDER BY lsn DESC LIMIT 20;
