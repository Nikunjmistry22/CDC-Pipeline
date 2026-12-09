# CDC-Pipeline

Real-time **Change Data Capture (CDC)** from PostgreSQL to Snowflake: every insert, update and delete in the source database is captured by **Debezium**, streamed through **Kafka**, and applied in Snowflake as upserts with **SCD Type 2** history. Postgres, Kafka and Debezium run with **Docker Compose**, in a **GitHub Codespace** (nothing to install) or on your own machine.

> **Status:** end to end working for CUSTOMERS (Postgres → Kafka → Snowflake RAW → STAGING + SCD2 HISTORY). ORDERS staging/history is the next exercise.
>
> Learning material: [docs/WHAT_WAS_BUILT.md](docs/WHAT_WAS_BUILT.md) (walkthrough) · [docs/QUESTIONNAIRE.md](docs/QUESTIONNAIRE.md) (questions, scenarios, trade-offs)

## Architecture

![CDC-Pipeline architecture](docs/architecture.svg)

<details>
<summary>Same flow as a Mermaid diagram</summary>

```mermaid
flowchart LR
    APP["Source app"] --> PG
    subgraph CS["GitHub Codespace · Docker Compose"]
        PG[("PostgreSQL 16<br/>wal_level = logical")]
        DBZ["Debezium<br/>PostgreSQL connector"]
        K[("Apache Kafka<br/>one topic per table")]
        SINK["Snowflake Kafka<br/>sink connector v4"]
    end
    subgraph SF["Snowflake · CDC_DB"]
        RAW[("RAW<br/>change events")]
        STG["STAGING<br/>MERGE = current state"]
        HIST["HISTORY<br/>SCD Type 2"]
    end
    PG -->|"WAL via logical<br/>replication slot"| DBZ
    DBZ -->|"JSON events"| K
    K --> SINK
    SINK -->|"Snowpipe Streaming"| RAW
    RAW -->|"stream _STG"| STG
    RAW -->|"stream _HIST"| HIST
```

</details>

## How it works

1. **Capture**: PostgreSQL writes every change to its write-ahead log (WAL). Debezium reads the WAL through a logical replication slot, so the source database is not queried or slowed down.
2. **Stream**: each change becomes an event (`op` = c/u/d, `before`, `after`, source LSN and timestamp) on a Kafka topic per table.
3. **Load**: the Snowflake Kafka connector lands events in a RAW table as they arrive.
4. **Apply**: a `MERGE` turns events into current-state upserts (deletes included), and an SCD Type 2 table keeps the full change history.
5. **Schema changes**: RAW stores each event as VARIANT JSON, so new source columns arrive without breaking ingestion; STAGING/HISTORY need a column added to use them.

## Tech stack

| Layer | Tools |
|---|---|
| Source | PostgreSQL (logical replication) |
| CDC | Debezium PostgreSQL connector on Kafka Connect |
| Streaming | Apache Kafka |
| Sink | Snowflake Kafka connector |
| Warehouse | Snowflake (RAW → STAGING → SCD2 history) |
| Runtime | Docker Compose |

## Repository layout

| Path | What it is |
|---|---|
| `.devcontainer/` | Codespaces config (Ubuntu + Docker, 2-core / 8 GB) |
| `docker-compose.yml` | Postgres 16, Kafka 4 (KRaft, no ZooKeeper), Kafka Connect, Kafka UI |
| `connect/Dockerfile` | Debezium Connect image + Snowflake Kafka connector v4 |
| `postgres/` | Source schema, seed data, `cdc_user`, publication `cdc_pub` |
| `connectors/` | Connector configs (secrets come from env vars via `${env:...}`) |
| `snowflake/` | `00_setup` → `01_raw` → `02_staging` → `03_history` |
| `scripts/` | Register connectors, generate the Snowflake key, simulate changes |

## Run it in GitHub Codespaces (free)

Free personal accounts get 120 core-hours a month: about 60 hours on this 2-core machine. Stop the Codespace when you're done (it also stops itself after 30 minutes idle).

1. On GitHub: **Code → Codespaces → Create codespace on main**. `.env` is created from `.env.example`; change the two passwords in it.
2. Start the stack (the first build downloads the Snowflake connector, about 170 MB):
   ```bash
   docker compose up -d --build
   docker compose ps
   ```
3. Open **Kafka UI** from the **Ports** tab (port 8080).

### Phase 1: Postgres → Debezium → Kafka (no Snowflake needed)

```bash
bash scripts/register-connector.sh postgres-source
bash scripts/simulate-changes.sh 20
```

In Kafka UI, open topics `cdc.public.customers` and `cdc.public.orders`. Look at `op` (`r` snapshot, `c` insert, `u` update, `d` delete), `before`, `after` and `source.lsn`.

Useful checks:
```bash
docker compose exec postgres psql -U postgres -d shop -c "SELECT slot_name, active, confirmed_flush_lsn FROM pg_replication_slots;"
docker compose exec postgres psql -U postgres -d shop -c "SELECT * FROM customers ORDER BY id;"
```

### Phase 2: Kafka → Snowflake RAW

1. Generate the connector's key pair (writes the private key into `.env`, prints the public key):
   ```bash
   bash scripts/gen-snowflake-key.sh
   ```
2. In a Snowflake worksheet, paste the public key into `snowflake/00_setup.sql`, then run `00_setup.sql` and `01_raw.sql`. Put the URL that `00_setup.sql` prints into `SNOWFLAKE_URL` in `.env`.
3. Restart Connect so it picks up the new `.env` values, then start the sink:
   ```bash
   docker compose up -d connect
   bash scripts/register-connector.sh snowflake-sink
   ```
4. Query `CDC_DB.RAW.CUSTOMERS_EVENTS` in Snowflake.

### Phase 3: STAGING (current state) and HISTORY (SCD Type 2)

Run `02_staging.sql` and `03_history.sql`. Then generate more changes and apply them:

```sql
CALL CDC_DB.HISTORY.APPLY_CUSTOMERS_SCD2();
SELECT * FROM CDC_DB.STAGING.CUSTOMERS ORDER BY ID;
SELECT * FROM CDC_DB.HISTORY.CUSTOMERS_SCD2 ORDER BY ID, VALID_FROM;
```

The tasks in those files are created **suspended**. Resume them only while you're testing, and suspend them afterwards.

### Exercises

- Build `STAGING.ORDERS` and `HISTORY.ORDERS_SCD2` using the CUSTOMERS pattern.
- Stop the source connector, make changes, start it again: nothing is lost (the replication slot keeps the WAL).
- Add a column in Postgres (`ALTER TABLE customers ADD COLUMN phone TEXT;`) and follow it downstream.
- The sink is at-least-once: make the SCD2 procedure ignore events whose LSN is already in history.

### Cost control

- Snowflake is the only paid part. Streaming ingest is billed per GB ingested (tiny here), and `CDC_WH` (XS) sleeps after 60 s.
- When you finish: `docker compose stop`, suspend the tasks, and stop the Codespace.
- Full reset (deletes the Postgres and Kafka data and the replication slot): `docker compose down -v`.

### Troubleshooting

- Connector status: `curl -s localhost:8083/connectors/<name>/status | jq`
- Connect logs: `docker compose logs -f connect`
- Secrets live in `.env` inside the Codespace. If you delete the Codespace, run `gen-snowflake-key.sh` again and `ALTER USER CDC_CONNECTOR SET RSA_PUBLIC_KEY = '...'`.
