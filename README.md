# SyncPulse

SyncPulse streams committed MySQL order changes to a React dashboard over WebSockets. The source is the MySQL binary log, so changes made directly in SQL and changes made through the REST API flow through the same pipeline.

## Dashboard preview

![SyncPulse dashboard showing the live connection, MySQL source, event volume, and recent order changes](docs/dashboard.png)

The screenshot uses the seeded demo orders. Follow the [direct SQL demo](#demonstrate-direct-sql) below to see changes appear in two browser tabs.

## Run locally

Requirements are Docker with Compose v2. From the project directory, run:

```sh
cp .env.example .env
docker compose up --build -d
docker compose ps
```

Open <http://localhost:3000>. The dashboard, REST API, and WebSocket endpoint share one origin. The stack seeds a handful of orders during first initialization. API documentation lives at <http://localhost:3000/docs>.

The Compose port binds to loopback. The example credentials are for local demos. Change them in `.env` before first initialization if needed. MySQL initializes its accounts when the volume is empty. For a remote demo, use a private authenticated proxy and configure its origin with `ALLOWED_ORIGINS`. The app has a single trusted demo workspace and no own sign-in or role enforcement.

## Host a public demo

Deploy a fresh demo database and set `SYNCPULSE_PUBLIC_DEMO=1` on the app. Visitors can browse orders and subscribe to live changes. The app blocks REST writes, and the operator can still enter demo changes through the private MySQL connection. Set unique passwords before initializing the database.

### GitHub Codespaces

Create a Codespace from this repository. The dev container starts the read-only demo with Docker Compose and forwards port 3000. To share it, open the **Ports** tab, change port 3000's visibility to **Public**, and copy its forwarded address. The link serves the app while the Codespace is running. Codespaces usage counts toward your GitHub account's quota.

If you need to start the stack manually from the Codespace terminal, run:

```sh
bash .devcontainer/start-demo.sh
```

## Demonstrate direct SQL

Open the dashboard in two tabs, then start the MySQL client:

```sh
docker compose exec mysql sh -c 'MYSQL_PWD="$MYSQL_APP_PASSWORD" mysql -usyncpulse_app demo_source'
```

Run each statement separately and watch both tabs:

```sql
INSERT INTO orders (customer_name, product_name) VALUES ('Demo customer', 'Keyboard');
SET @demo_order = LAST_INSERT_ID();
UPDATE orders SET status = 'shipped' WHERE id = @demo_order;
DELETE FROM orders WHERE id = @demo_order;
```

Select an event to see its before and after images. The Event Explorer searches history and filters by operation. Pausing the feed freezes what the explorer displays while capture continues. The Playground writes validated demo orders, and Record Timeline can look up the history of an order after deletion.

## Pipeline and recovery

```text
InnoDB orders → MySQL row binlog → CDC thread → history + snapshot + checkpoint
                                                        ↓
                                              FastAPI → WebSocket → React
```

The reader tracks row events until the MySQL transaction commit marker. A single writer persists the event batch, a derived order snapshot, and the binlog checkpoint in one metadata transaction. The gateway publishes after that transaction commits. A unique key built from the MySQL server UUID, binlog filename, position, and row ordinal provides deduplication. The app and the replication reader use separate MySQL accounts, and the allowlist excludes the metadata schema.

On connect and reconnect, the dashboard subscribes first, buffers live changes, loads the snapshot with its sequence watermark, then applies buffered events that follow it. Other clients can send an `after_seq` cursor with a subscription to request up to 1,000 events from durable history. Bounded per-client queues close slow connections so the client can resync. The browser receives stream status over its existing socket.

The bootstrap assumes a fresh demo source with the initial binlog still available. A missing required binlog or a changed source UUID puts capture in a resync-required state. A general-purpose consistent snapshot bootstrap is future work. Run one API process and one CDC reader. The demo supports InnoDB order DML. Schema changes, XA, source failover, and replication of arbitrary tables are outside the supported scope. Event history is retained for the lifetime of the metadata volume.

## Verify

The smoke test uses a running demo stack, opens two WebSocket clients, and writes directly to MySQL. It checks transaction ordering, rollback, before and after images, reconnect catch-up, the order snapshot, and subscription validation.

```sh
docker compose exec -T app python - < backend/tests/smoke.py
cd frontend
npm ci
npm run build
```

For a host-based run, set `MYSQL_HOST`, `MYSQL_PORT`, `MYSQL_APP_PASSWORD`, and `TEST_HTTP` as needed and run `python backend/tests/smoke.py` in the backend virtual environment. The Compose MySQL service is private to its network by default.

## Scope

This delivery covers the Orders CDC assignment, durable history, and the monitoring dashboard. Multi-table workspaces, app authentication, timed historical replay, automation rules, alerts, webhooks, and performance benchmarking remain roadmap items.
