# Postgres → Kafka change data capture (stage 1)

Every insert, update and delete in a Postgres database shows up as a message in a Kafka topic within a few seconds.

This stage uses:
- **Postgres 18.7** as the source database
- **Debezium 3.8** running on **Kafka Connect** to read Postgres's change log
- **Kafka 4.4** in single-node KRaft mode (no ZooKeeper) as the broker
- **Docker Compose** to run all three

## Prerequisites

- Docker Desktop (or Docker Engine with the Compose plugin)
- `bash`, `curl` and `sed`, which are already on macOS and Linux
- Ports **5433**, **8083** and **9092** free on your machine. Port 5433 is used instead of 5432 so it doesn't clash with a local Postgres.

## Setup

1. Copy the example environment file and choose a password:

   ```bash
   cp .env.example .env
   # then edit .env and change POSTGRES_PASSWORD
   ```

   `.env` is git-ignored, so your password stays on your machine.

2. Start the containers:

   ```bash
   docker compose up -d
   ```

   The first run downloads three images, which takes a few minutes.

3. Wait until Kafka and Postgres are healthy:

   ```bash
   docker compose ps
   ```

   `kafka` and `postgres` should show `(healthy)`. `connect` should show `running`.

4. Wait until the Connect REST API answers. It can take about a minute after `up -d`. This should print `[]`:

   ```bash
   curl localhost:8083/connectors
   ```

   Then register the Debezium connector:

   ```bash
   bash scripts/register-connector.sh
   ```

   If the script fails with `curl: (56)`, Connect is still starting. Wait and run it again.

5. Check that the connector and its task are running:

   ```bash
   curl localhost:8083/connectors/shop-connector/status
   ```

   Both `"state":"RUNNING"` entries should appear, one for the connector and one for the task.

On the first start, Postgres runs `postgres/init.sql` automatically. It creates the `customers` and `orders` tables and inserts 5 rows into each. If you already had a volume from an earlier start, the script is skipped. In that case, run it by hand:

```bash
docker compose exec -T postgres psql -U shop_user -d shop < postgres/init.sql
```

## Testing it

Read both topics from the beginning. You should see 10 snapshot events with `"op":"r"`:

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic shop.public.customers \
  --from-beginning --max-messages 5 --timeout-ms 15000
```

Change a row and watch the new event arrive. Run this, then read the topic again with the same command:

```bash
docker compose exec -T postgres psql -U shop_user -d shop \
  -c "UPDATE customers SET name = 'Asha Iyer' WHERE id = 1;"
```

The new event has `"op":"u"`, with the full old row in `before` and the new row in `after`.

To test the restart, stop Connect, change some rows, and start it again:

```bash
docker compose stop connect
# make some changes with psql
docker compose start connect
```

The changes arrive once Connect is back, because Debezium resumes from the position it saved.

## How the flow works

1. Postgres writes every change to its **write-ahead log (WAL)**. Logical decoding is turned on with `wal_level=logical`.
2. A **replication slot** keeps the WAL from being deleted until Debezium has read it.
3. **Debezium**, running inside **Kafka Connect**, reads the changes and turns each one into a JSON event.
4. Connect sends each event to a Kafka topic named `shop.<schema>.<table>`:
   - `shop.public.customers`
   - `shop.public.orders`
5. Connect saves its read position in the `connect_offsets` topic, so it can resume after a restart.

Event fields:
- `op`: `r` for a snapshot read, `c` for insert, `u` for update, `d` for delete
- `before`: the old row (for `u` and `d`)
- `after`: the new row (for `r`, `c` and `u`)
- `source.lsn`: the position in the WAL

A delete produces two messages. The second has a null value, called a **tombstone**.

## Stopping and cleaning up

- `docker compose stop` pauses the containers and keeps all data.
- `docker compose down` removes the containers and keeps the `pgdata` (Postgres) and `kafkadata` (Kafka topics and connector config) volumes.
- `docker compose down -v` also deletes both volumes. Postgres data, Kafka topics and the registered connector are all lost. Only use it when you want a clean start, and then run the register step again.

## Troubleshooting

- **`bind: address already in use` on port 5433, 8083 or 9092:** another program is using that port. Find it with `lsof -nP -iTCP:<port> -sTCP:LISTEN`.
- **Connect returns `Connection refused` on 8083:** Connect is still starting. Wait a few seconds and try again.
- **Connector task is `FAILED`:** check the logs with `docker compose logs connect`.
