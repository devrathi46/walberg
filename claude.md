# CDC pipeline: Postgres to Iceberg

Full project: Postgres → Debezium → Kafka → Java consumer → Iceberg, later on local Kubernetes.

**Current stage: 1 of 5.** Build only stage 1.

## Stage 1 goal

Change a row in Postgres and see that change appear in a Kafka topic within a few seconds.

**In scope:** Docker Compose, Postgres, Kafka, Debezium on Kafka Connect, sample events, README.

**Out of scope:** Java code, Iceberg, object storage, Kubernetes, Avro, schema registry, Flink, Terraform, monitoring, UI tools. Do not add these or scaffold for them, even if they seem useful.

## How to work with me

I am building this to learn, and I must be able to explain all of it in an interview.

- Work on one step at a time. Stop after each step and wait for me.
- Before writing a file, explain the concept in a few plain sentences, with an analogy if it helps. Then show the code.
- You may write boilerplate: Compose file, config, scripts.
- When something fails, tell me what the error means and where to look before fixing it.
- After each step, ask me one short question to check that I understood it.
- Ask before adding any service, tool or dependency not listed here.
- Do not say a step works until you have run its check and seen the output.
- Ask before running anything that deletes data, including `docker compose down -v`.

## Stack

| Part | Use |
|---|---|
| Source database | Postgres 18 |
| CDC | Debezium 3.8 on Kafka Connect, image from `quay.io/debezium/connect` |
| Broker | Kafka 4.x, official `apache/kafka` image, single node in KRaft mode (no ZooKeeper) |
| Runtime | Docker Compose |

Confirm that each exact image tag exists before using it, then pin it. Never use `latest`.

## Target layout

```
.
├── CLAUDE.md
├── README.md
├── docker-compose.yml
├── postgres/init.sql
├── debezium/connector.json
├── scripts/register-connector.sh
└── samples/
    ├── insert.json
    ├── update.json
    └── delete.json
```

## Design decisions

**Postgres**
- Start with `wal_level=logical`. Debezium cannot read changes without it.
- Database name: `shop`.
- `customers`: `id` primary key, `name`, `email`, `updated_at`.
- `orders`: `id` primary key, `customer_id` foreign key, `amount NUMERIC(10,2)`, `status`, `updated_at`.
- Seed 5 rows in each table.
- Set `REPLICA IDENTITY FULL` on both tables, so `before` holds the full old row on updates and deletes.
- Use a named volume. Postgres 18 images changed the data directory layout, so check the image docs for the correct mount path.

**Kafka**
- Two listeners: one for containers, one for tools on the host.
- One broker, so internal topics need a replication factor of 1.

**Debezium connector**
- `plugin.name`: `pgoutput`
- `topic.prefix`: `shop`, giving topics `shop.public.customers` and `shop.public.orders`
- `table.include.list`: `public.customers,public.orders`
- `snapshot.mode`: `initial`
- `decimal.handling.mode`: `string`. By default, decimals arrive as encoded bytes that are unreadable in JSON.
- Set `slot.name` and `publication.name` explicitly.
- JSON converters for key and value, with schemas disabled.

Credentials here are for local use only. Keep them in `.env`, add `.env` to `.gitignore`, and commit a `.env.example`. `connector.json` must not contain the real password: have the register script fill it in from `.env`.

## Steps

| # | Step | Check |
|---|---|---|
| 1 | Compose file with Postgres, Kafka and Connect | All three containers stay up, and the Connect REST API answers on port 8083 |
| 2 | Tables and seed data | `SHOW wal_level;` returns `logical`, and both tables have 5 rows |
| 3 | Register the connector | Connector **and** its task both show `RUNNING` |
| 4 | Read both topics from the beginning | 10 snapshot events appear, with `op` = `r` |
| 5 | Insert, update and delete one row | Events with `op` = `c`, `u` and `d` appear. Save one of each in `samples/` |
| 6 | Restart test: stop Connect, change 3 rows, start Connect | All 3 changes arrive |
| 7 | README, then run from a fresh clone | Works using only the README |

For step 6, use `docker compose stop` and `start`. Do not remove volumes.

## Expected behaviour that looks like a bug

- A delete produces two messages. The second has a null value and is called a tombstone.
- The first events have `op` = `r`, not `c`, because they come from the initial snapshot.
- `init.sql` runs only when the Postgres volume is empty. Later edits to it have no effect on an existing volume.
- While Debezium is stopped, its replication slot makes Postgres keep WAL files, so disk use grows.

## Stage 1 is complete when

- [ ] `docker compose up -d` plus one register command starts everything
- [ ] Inserts, updates and deletes on both tables reach Kafka
- [ ] Changes made while Debezium was stopped still arrive
- [ ] Three sample events are saved in `samples/`
- [ ] The README covers setup, how to test it, and a short explanation of the flow
- [ ] I can answer these without notes:
  1. What is the WAL, and why read it instead of querying the tables?
  2. What does a replication slot do, and why was nothing lost during the restart test?
  3. What do `before`, `after`, `op` and `source.lsn` mean?
  4. Why do changes to the same row stay in order in Kafka?

When every box is ticked, quiz me on the four questions one at a time. Then stop. Do not start stage 2.