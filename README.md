# cdc-streaming-pipeline

Real-time **Change Data Capture (CDC)** from PostgreSQL to Snowflake: every insert, update and delete in the source database is captured by **Debezium**, streamed through **Kafka**, and applied in Snowflake as upserts with **SCD Type 2** history. Debezium and Kafka run locally with **Docker Compose**.

> **Status: in progress.** The architecture below is the target design; components are being built step by step.

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Source"]
        PG[("PostgreSQL<br/>wal_level = logical")]
    end

    subgraph DOCKER["Docker Compose"]
        DBZ["Debezium<br/>PostgreSQL connector<br/>(Kafka Connect)"]
        K[("Apache Kafka<br/>one topic per table")]
        SINK["Snowflake Kafka<br/>sink connector"]
    end

    subgraph SF["Snowflake"]
        RAW[("RAW<br/>change events")]
        STG["STAGING<br/>MERGE upserts"]
        HIST["HISTORY<br/>SCD Type 2"]
    end

    PG -->|"WAL via logical<br/>replication slot"| DBZ
    DBZ -->|"insert / update / delete<br/>events"| K
    K --> SINK
    SINK --> RAW
    RAW --> STG --> HIST
```

## How it works

1. **Capture**: PostgreSQL writes every change to its write-ahead log (WAL). Debezium reads the WAL through a logical replication slot, so the source database is not queried or slowed down.
2. **Stream**: each change becomes an event (`op` = c/u/d, `before`, `after`, source LSN and timestamp) on a Kafka topic per table.
3. **Load**: the Snowflake Kafka connector lands events in a RAW table as they arrive.
4. **Apply**: a `MERGE` turns events into current-state upserts (deletes included), and an SCD Type 2 table keeps the full change history.
5. **Schema changes**: new source columns are picked up from the event schema and added downstream.

## Tech stack

| Layer | Tools |
|---|---|
| Source | PostgreSQL (logical replication) |
| CDC | Debezium PostgreSQL connector on Kafka Connect |
| Streaming | Apache Kafka |
| Sink | Snowflake Kafka connector |
| Warehouse | Snowflake (RAW → STAGING → SCD2 history) |
| Runtime | Docker Compose |
