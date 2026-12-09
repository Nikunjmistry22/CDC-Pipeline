# What was built, and why

This note explains every piece added to the repo, how the pieces talk to each other, and what to do next.
Read it once end to end, then use the README as the step-by-step runbook.

---

## 1. The big picture

```
 Postgres (shop DB)
   │  every INSERT / UPDATE / DELETE is written to the WAL (write-ahead log)
   ▼
 Debezium (a "source connector" running inside Kafka Connect)
   │  reads the WAL through a replication slot and turns each change into a JSON event
   ▼
 Kafka topics:  cdc.public.customers   cdc.public.orders
   │  events wait here, in order, until consumers read them
   ▼
 Snowflake Kafka connector (a "sink connector", also inside Kafka Connect)
   │  pushes events into Snowflake with Snowpipe Streaming
   ▼
 Snowflake  RAW.CUSTOMERS_RAW   (one row per event, as VARIANT JSON)
   │  Streams + MERGE
   ▼
 STAGING.CUSTOMERS              (current state: looks like the Postgres table)
 HISTORY.CUSTOMERS_SCD2         (every version of every row, with valid_from / valid_to)
```

Everything except Snowflake runs in Docker containers inside a **GitHub Codespace**,
a free Linux VM in the cloud that you open in the browser.

---

## 2. Why these choices

| Decision | Why |
|---|---|
| **Kafka self-hosted, not Confluent Cloud** | Apache Kafka is free and open source. Only the hosted service costs money. |
| **Kafka in KRaft mode** | Kafka 4 no longer needs ZooKeeper: one container instead of two, less RAM. |
| **GitHub Codespaces** | Nothing to install on the laptop; 120 free core-hours a month (≈60 h on the 2-core machine used here). |
| **Debezium's Connect image** | It already contains the Debezium Postgres connector; we only add the Snowflake jar. |
| **Snowflake connector v4** | The current GA version. It only uses Snowpipe Streaming (low latency, no warehouse needed for loading). It is a rewrite, so v2/v3 tutorials online have different settings. |
| **JSON events, schemas disabled** | Easy to read in Kafka UI and in Snowflake VARIANT columns. (Avro + Schema Registry is the production alternative.) |
| **`REPLICA IDENTITY FULL` on the tables** | Update and delete events then carry the full old row in `before`, not only the id. Great for learning and for SCD2. |
| **Separate `cdc_user` in Postgres** | Debezium gets only REPLICATION + SELECT, not superuser. |
| **Secrets via `${env:...}`** | Passwords and the Snowflake key live only in `.env` (git-ignored). Connector configs and the Connect REST API never show them. |
| **Snowflake tasks created SUSPENDED** | Tasks wake the warehouse and cost credits; you turn them on only while testing. |

---

## 3. File by file

### `.devcontainer/devcontainer.json`
Tells Codespaces how to build your cloud machine:
- Ubuntu image + the **docker-in-docker** feature, so `docker compose` works inside the Codespace.
- Asks for 2 CPUs / 8 GB RAM (enough, and cheapest in free hours).
- Forwards ports 8080 (Kafka UI) and 8083 (Kafka Connect REST API).
- On creation: installs `jq` (pretty JSON) and copies `.env.example` to `.env`.

### `docker-compose.yml`
Four services:

| Service | Image | Job |
|---|---|---|
| `postgres` | `postgres:16` | The source DB `shop`. Started with `wal_level=logical` (required for CDC) and `max_slot_wal_keep_size=1GB` so a stopped connector can't fill the disk with WAL. |
| `kafka` | `apache/kafka:4.1.1` | Single broker + controller (KRaft). Replication factors are 1 because there is only one broker. |
| `connect` | built from `connect/Dockerfile` | Kafka Connect worker that runs both connectors. Stores its own state in Kafka topics `_connect_configs`, `_connect_offsets`, `_connect_status`. |
| `kafka-ui` | `kafbat/kafka-ui` | Web UI to browse topics, messages and connectors. |

Volumes `pg_data` and `kafka_data` keep data when you stop and start the Codespace.

### `connect/Dockerfile`
Starts from `quay.io/debezium/connect:3.7` and downloads into the plugin folder:
- `snowflake-kafka-connector-4.5.0.jar` (≈170 MB, includes the native Snowpipe Streaming SDK)
- `bc-fips` and `bcpkix-fips` (Bouncy Castle crypto jars Snowflake's docs say the Maven build needs)

### `.env.example` → `.env`
Template for secrets. `.env` is in `.gitignore` and never pushed.

### `postgres/init.sh` + `postgres/schema.sql`
Run automatically **once**, the first time the Postgres volume is created:
1. Creates `customers` and `orders` (orders → customers with `ON DELETE CASCADE`).
2. Sets `REPLICA IDENTITY FULL`.
3. Creates `cdc_user` with the password from `.env`.
4. Creates publication `cdc_pub` (the list of tables Postgres will publish to Debezium).
5. Inserts 5 customers and 5 orders.

To re-run them you must delete the volume: `docker compose down -v`.

### `connectors/postgres-source.json` (Debezium)
Key settings:
- `topic.prefix = cdc` → topic names are `cdc.<schema>.<table>`.
- `plugin.name = pgoutput` → Postgres's built-in logical decoding plugin (no extensions needed).
- `slot.name = cdc_slot` → the replication slot. It remembers how far Debezium has read, so nothing is lost while the connector is stopped.
- `snapshot.mode = initial` → on first start, reads all existing rows (events with `op = r`), then streams changes.
- `decimal.handling.mode = string` → `amount` arrives as `"1250.00"`, not as encoded bytes.
- `tombstones.on.delete = false` → no extra null message after each delete (the sink doesn't need it).

### `connectors/snowflake-sink.json` (Snowflake connector v4)
- `topics` + `snowflake.topic2table.map` → topic `cdc.public.customers` goes to table `CUSTOMERS_RAW`, and so on.
- `snowflake.enable.schematization = false` → the table keeps 2 VARIANT columns: `RECORD_METADATA` (Kafka info) and `RECORD_CONTENT` (the Debezium event). In v4 the default is `true`, so this has to be set.
- `snowflake.streaming.validate.compatibility.with.classic = false` → skips the v3-migration check (Snowflake's docs say to set this for new installs).
- Role `CDC_ROLE`, database `CDC_DB`, schema `RAW`, all created by `snowflake/00_setup.sql`.

### `scripts/`
| Script | What it does |
|---|---|
| `register-connector.sh <name>` | Waits for Connect, `PUT`s `connectors/<name>.json` (creates or updates), prints status. |
| `simulate-changes.sh [n]` | Random inserts, updates and deletes in Postgres, one per second. |
| `gen-snowflake-key.sh` | Creates an RSA key pair in `secrets/` (git-ignored), writes the private key into `.env`, prints the public key for Snowflake. |

### `snowflake/`
Run in order in a Snowflake worksheet:

| File | What it does |
|---|---|
| `00_setup.sql` | As ACCOUNTADMIN: XS warehouse `CDC_WH` (auto-suspend 60 s), role `CDC_ROLE`, database `CDC_DB` owned by that role, service user `CDC_CONNECTOR` with key-pair login, schemas `RAW`, `STAGING`, `HISTORY`. Prints your account URL. |
| `01_raw.sql` | Creates `CUSTOMERS_RAW` / `ORDERS_RAW` and a readable view `CUSTOMERS_EVENTS`. |
| `02_staging.sql` | `STAGING.CUSTOMERS` + a **stream** on RAW + a **MERGE**: keeps only the latest event per id (by LSN), deletes on `op = d`, upserts the rest. Optional task, created suspended. |
| `03_history.sql` | `HISTORY.CUSTOMERS_SCD2` + its own stream + procedure `APPLY_CUSTOMERS_SCD2()`: closes the current version of every changed id, then inserts each event as a new version (`LEAD` over LSN gives `valid_to`). Optional task, created suspended. |

---

## 4. Concepts to understand while you run it

**WAL and LSN**: Postgres writes every change to the write-ahead log before applying it. Each position in the WAL is an LSN (log sequence number). LSN order = commit order, which is why the SQL sorts by `source.lsn`.

**Replication slot**: a bookmark in the WAL. Postgres keeps WAL from the bookmark onward until Debezium confirms it has read it. Good: no data loss when the connector is down. Risk: WAL piles up if the connector is down for long (hence `max_slot_wal_keep_size`).

**Publication**: the list of tables whose changes Postgres sends.

**Debezium event shape** (what you'll see in Kafka UI and in `RECORD_CONTENT`):
```json
{
  "before": { "id": 2, "city": "Pune",   ... },   // null for inserts
  "after":  { "id": 2, "city": "Mumbai", ... },   // null for deletes
  "source": { "lsn": 26871520, "ts_ms": 1765270000000, "table": "customers", ... },
  "op": "u",            // r = snapshot, c = create, u = update, d = delete
  "ts_ms": 1765270000123
}
```

**Snowflake stream**: a bookmark on a table. Reading it inside a DML statement (MERGE / INSERT) that commits moves the bookmark forward. Two consumers (staging and history) need two streams.

**At-least-once delivery**: after a crash, Kafka Connect can resend some events. The MERGE handles that naturally (same final state). The SCD2 procedure could insert a duplicate version; fixing that is one of the exercises.

---

## 5. What to do next

### Step 1: open the Codespace
GitHub → repo **CDC-Pipeline** → **Code** → **Codespaces** → **Create codespace on main**.
Wait for it to build (first time takes a few minutes). Then in its terminal:
```bash
nano .env                         # change POSTGRES_PASSWORD and CDC_DB_PASSWORD
docker compose up -d --build      # first build downloads ~170 MB
docker compose ps                 # all 4 services should be "running" / "healthy"
```

### Step 2: Phase 1 (no Snowflake needed)
```bash
bash scripts/register-connector.sh postgres-source   # expect "state": "RUNNING"
bash scripts/simulate-changes.sh 20
```
Open the **Ports** tab → port 8080 → Kafka UI → Topics → `cdc.public.customers` → Messages.
Find one event of each type (`r`, `c`, `u`, `d`) and compare `before` and `after`.

### Step 3: Phase 2 (Snowflake RAW)
1. Create a Snowflake trial if you don't have an account you're allowed to use.
2. `bash scripts/gen-snowflake-key.sh` → copy the printed public key.
3. In Snowflake: paste it into `00_setup.sql`, run `00_setup.sql`, then `01_raw.sql`.
4. Put the printed URL into `SNOWFLAKE_URL` in `.env`.
5. `docker compose up -d connect` then `bash scripts/register-connector.sh snowflake-sink`.
6. In Snowflake: `SELECT * FROM CDC_DB.RAW.CUSTOMERS_EVENTS;`

### Step 4: Phase 3 (STAGING + SCD2)
Run `02_staging.sql` and `03_history.sql`, make more changes, `CALL CDC_DB.HISTORY.APPLY_CUSTOMERS_SCD2();`,
and compare `STAGING.CUSTOMERS` with Postgres.

### Step 5: exercises (the real learning)
1. Build `STAGING.ORDERS` and `HISTORY.ORDERS_SCD2` yourself.
2. Stop the source connector, change data, start it again; confirm nothing was lost.
3. Add a column in Postgres and follow it through every layer.
4. Make the SCD2 procedure idempotent (skip LSNs already in history).

### When you stop for the day
```bash
docker compose stop
```
Suspend any Snowflake tasks you resumed, then stop the Codespace (GitHub → Codespaces → ⋯ → Stop).

---

## 6. If something breaks

| Symptom | First thing to check |
|---|---|
| A container keeps restarting | `docker compose logs <service>` |
| Connector state `FAILED` | `curl -s localhost:8083/connectors/<name>/status \| jq` shows the error trace |
| No topics in Kafka UI | Is `postgres-source` RUNNING? Did you run `simulate-changes.sh`? |
| Snowflake auth error | `SNOWFLAKE_URL` / key in `.env`, then `docker compose up -d connect` to reload it |
| Snowflake privilege error | Did `00_setup.sql` run fully as ACCOUNTADMIN? |
| Want a clean start | `docker compose down -v` (wipes Postgres, Kafka and the slot) |

Not yet verified by a real run: whether the v4 connector needs the Bouncy Castle jars for an unencrypted key,
and which table-name casing it uses (the configs avoid the question by pre-creating tables and mapping topics explicitly).
