# Day 03 — Moving stock reservation out of the request

Day 02 measured a checkout that does everything inside the request. A slower payment moved the p50 by
the same amount, and a declined payment kept the deducted stock. Day 03 takes the stock deduction out
of the request. `POST /orders` stores the order as `PENDING`, publishes an `OrderCreated` event, and
answers `202 Accepted`. A new `inventory-worker` consumes the event and moves the order to `RESERVED`
or `OUT_OF_STOCK`. This lesson measures:

1. How long a `202` takes, and how much longer the order needs to leave `PENDING`.
2. Where an order ends up while the worker is stopped.
3. Whether 30 orders racing for 20 units oversell.

| Checkpoint                                                                             | What runs                                                                                            |
| -------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| [Start at `day03-start`](https://github.com/chaugiakhang193/ShopFlow/tree/day03-start) | The synchronous checkout from Day 02 and its measurement script.                                     |
| [Answer at `day03-done`](https://github.com/chaugiakhang193/ShopFlow/tree/day03-done)  | `POST /orders` answers `202`, `inventory-worker` reserves stock, the script measures four scenarios. |

## 1. What changed between the checkpoints

Compare the two checkpoints without running the start one:

```bash
git diff --stat day03-start day03-done
```

```text
 .env.example                                 |   5 +-
 README.md                                    |  38 +-
 apps/inventory-worker/src/app.module.ts      |  20 +
 .../src/inventory/inventory.module.ts        |   9 +
 .../src/inventory/inventory.repository.ts    |  68 ++++
 .../src/inventory/order-created.consumer.ts  |  86 +++++
 ...
 58 files changed, 2254 insertions(+), 562 deletions(-)
```

The simulated payment and notification steps leave the order service. `inventory-worker` and the
messaging and contracts libraries are new. The measurement script grows a stopped-worker and a
contested-SKU scenario.

## 2. Run the answer commit by hand

Use Bash (Git Bash on Windows), Node.js 24.11 or later, Docker with Compose v2 support, and `curl`.
From the root of the ShopFlow clone, make a separate checkout for the lesson. It keeps this guide
available in the original checkout.

```bash
git worktree add --detach ../shopflow-day03 day03-done
cd ../shopflow-day03
cp .env.example .env
sed -i.bak -e 's/^POSTGRES_PORT=5437$/POSTGRES_PORT=15437/' \
  -e 's/^RABBITMQ_PORT=5674$/RABBITMQ_PORT=15675/' \
  -e 's/^RABBITMQ_UI_PORT=15674$/RABBITMQ_UI_PORT=15676/' \
  -e 's/^ORDER_SERVICE_PORT=3010$/ORDER_SERVICE_PORT=13010/' .env
docker compose -p shopflow-day03 up -d --wait
npm ci
npm run build
npm run db:migrate
npm run start:prod
```

The lesson uses ports `15437` (Postgres), `15675` and `15676` (RabbitMQ and its UI), and `13010`
(order-service), with its own Compose project and volumes. The repository's dev stack on its default
ports is not touched. The three terminals below all read the same `.env`. Nothing is exported.

Open a second and a third terminal at the root of the original clone. Each one moves into the
lesson checkout first. In the second terminal, start the worker:

```bash
cd ../shopflow-day03
npm run start:worker:prod
```

Send one order in a third terminal. The response goes into `RESPONSE`, and the next command reads
its `Location` header from there:

```bash
cd ../shopflow-day03
RESPONSE=$(curl -s -i -X POST http://127.0.0.1:13010/orders \
  -H "Content-Type: application/json" \
  -H "x-request-id: day03-order" \
  -d '{"sku":"MUG-01","quantity":1}')
printf '%s\n' "$RESPONSE"
```

It prints `202 Accepted` with a `Location` header and a body that says `PENDING` (other headers left
out):

```text
HTTP/1.1 202 Accepted
x-request-id: day03-order
Location: /orders/a3e988...

{"id":"a3e988...","sku":"MUG-01","quantity":1,"status":"PENDING"}
```

The seed SKU ships with 10 units. The row is stored and the broker confirmed the event. The
`Location` header points at the new order. Read it back:

```bash
LOCATION=$(printf '%s\n' "$RESPONSE" | tr -d '\r' | sed -n 's/^[Ll]ocation: //p')
curl -s "http://127.0.0.1:13010$LOCATION"; echo
```

```text
{"id":"a3e988...","sku":"MUG-01","quantity":1,"status":"RESERVED"}
```

A read that lands before the worker has finished still shows `PENDING`. Run the `curl` again.

The reservation ran in the worker, outside the request. The two log lines below come from the app
terminal and the worker terminal, labelled by process, with `level` and `time` left out. The
service logs the event id when it publishes, and the worker logs the same id as its request id. The
two lines match by that id:

```text
order-service     {"service":"order-service","reqId":"day03-order","op":"orders.publish","phase":"start","params":{"orderId":"a3e988...","eventId":"d0b0a6..."},"msg":"orders.publish start"}
inventory-worker  {"service":"inventory-worker","reqId":"d0b0a6...","op":"inventory.reserve","phase":"start","params":{"orderId":"a3e988...","sku":"MUG-01","quantity":1},"msg":"inventory.reserve start"}
```

Stop the worker with Ctrl+C in the second terminal and send three orders. The loop keeps each
`Location` in the `STOPPED` array:

```bash
STOPPED=()
for n in 1 2 3; do
  HEADERS=$(curl -s -D - -o /dev/null -X POST http://127.0.0.1:13010/orders \
    -H "Content-Type: application/json" -H "x-request-id: day03-stopped-$n" \
    -d '{"sku":"MUG-01","quantity":1}' | tr -d '\r')
  printf '%s\n' "$HEADERS" | grep -iE '^(HTTP|Location)'
  STOPPED+=("$(printf '%s\n' "$HEADERS" | sed -n 's/^[Ll]ocation: //p')")
done
```

```text
HTTP/1.1 202 Accepted
Location: /orders/826f63...
HTTP/1.1 202 Accepted
Location: /orders/d915c4...
HTTP/1.1 202 Accepted
Location: /orders/eadfb1...
```

Every request is still accepted. Read the three orders back:

```bash
for loc in "${STOPPED[@]}"; do curl -s "http://127.0.0.1:13010$loc"; echo; done
```

The first line reads:

```text
{"id":"826f63...","sku":"MUG-01","quantity":1,"status":"PENDING"}
```

All three read back as `PENDING`. The events sit in the queue. The broker's statistics can trail
the queue by a few seconds. Run the command again if the count looks wrong:

```bash
docker compose -p shopflow-day03 exec rabbitmq rabbitmqctl -q list_queues name type messages
```

```text
name                               type     messages
inventory-worker.order-created     quorum   3
```

Start the worker again with `npm run start:worker:prod`. The worker consumes the parked events. Run
the same read loop and the `list_queues` command again, and repeat the loop while any order still
shows `PENDING`. The three orders read back as `RESERVED`, and the queue is empty again:

```text
{"id":"826f63...","sku":"MUG-01","quantity":1,"status":"RESERVED"}
{"id":"d915c4...","sku":"MUG-01","quantity":1,"status":"RESERVED"}
{"id":"eadfb1...","sku":"MUG-01","quantity":1,"status":"RESERVED"}
```

```text
name                               type     messages
inventory-worker.order-created     quorum   0
```

MUG-01 started with 10 units and four orders have taken four. The stock numbers here assume a fresh
lesson volume. Check the stock, order 12 units, and check it again. The psql one-liner reads the
lesson's Postgres:

```bash
docker compose -p shopflow-day03 exec postgres psql -U shopflow -d shopflow -t -c \
  "SELECT available FROM stock_items WHERE sku = 'MUG-01';"
# 6

HEADERS=$(curl -s -D - -o /dev/null -X POST http://127.0.0.1:13010/orders \
  -H "Content-Type: application/json" -H "x-request-id: day03-oos" \
  -d '{"sku":"MUG-01","quantity":12}' | tr -d '\r')
printf '%s\n' "$HEADERS" | grep -iE '^(HTTP|Location)'
# HTTP/1.1 202 Accepted
# Location: /orders/25748b...

LOCATION=$(printf '%s\n' "$HEADERS" | sed -n 's/^[Ll]ocation: //p')
curl -s "http://127.0.0.1:13010$LOCATION"; echo
# {"id":"25748b...","sku":"MUG-01","quantity":12,"status":"OUT_OF_STOCK"}
```

Repeat the last `curl` while it shows `PENDING`. Once it shows `OUT_OF_STOCK`, check the stock again:

```bash
docker compose -p shopflow-day03 exec postgres psql -U shopflow -d shopflow -t -c \
  "SELECT available FROM stock_items WHERE sku = 'MUG-01';"
# 6
```

The order is still accepted, the worker answers `OUT_OF_STOCK`, and the stock stays at 6. An unknown
SKU answers before any row is written
([recordPending](https://github.com/chaugiakhang193/ShopFlow/blob/day03-done/apps/order-service/src/orders/orders.repository.ts#L30-L47)):

```bash
curl -s -w '\nHTTP %{http_code}\n' -X POST http://127.0.0.1:13010/orders \
  -H "Content-Type: application/json" -d '{"sku":"MUG-99","quantity":1}'
```

```text
{"statusCode":404,"code":"SKU_NOT_FOUND","message":"sku MUG-99 does not exist"}
HTTP 404
```

Before measuring, write down three predictions:

- the p50 of 60 orders sent over 4 connections while the worker runs (Day 02's synchronous checkout
  measured about 206 ms at the 150 ms payment delay);
- how much wall time passes until all 60 orders have left `PENDING`;
- how 30 orders on a SKU with 20 units end up.

## 3. Run the measurement script

Stop the app and the worker with Ctrl+C in the first two terminals. The script starts its own
processes from `dist/`. A worker left running would consume events and break the stopped-worker
check. Then run:

```bash
npm run measure:orders
```

The script takes about 25 to 30 seconds and prints 6 JSON lines. Three lines are reserve batches.
The next two are the stopped-worker batch and the resumed-worker batch, and the last one is the
contested SKU. The reserve batches, the stopped-worker batch and the contested batch each order
from their own `BENCH-` SKU. The resumed-worker line follows the orders of the stopped-worker batch.
The script checks the stored orders before it prints a line. Batches that send orders also check
the HTTP status codes, and the reserve and contested batches check the remaining stock. The script
deletes every `BENCH-` SKU it created before it exits. One run printed:

```text
{"round":1,"connections":4,"amount":60,"http":{"202":60},"reserved":60,"p50Ms":24.4685,"p95Ms":31.0844,"lastResponseMs":382,"reserveMs":554}
{"round":2,"connections":4,"amount":60,"http":{"202":60},"reserved":60,"p50Ms":17.2687,"p95Ms":27.3048,"lastResponseMs":286,"reserveMs":423}
{"round":3,"connections":4,"amount":60,"http":{"202":60},"reserved":60,"p50Ms":18.1661,"p95Ms":24.4834,"lastResponseMs":281,"reserveMs":393}
{"run":"m3-stopped","connections":4,"amount":10,"http":{"202":10},"pending":10,"queueDepth":10,"sku":"BENCH-0086FF5217494747BECDDFAC"}
{"run":"m3-resumed","connections":4,"amount":10,"reserved":10,"queueDepth":0,"drainMs":2709}
{"run":"m4","connections":4,"amount":30,"http":{"202":30},"reserved":20,"outOfStock":10,"stockAfter":0}
```

A reserve batch sends 8 warm-up orders, then 60 measured orders over 4 connections. `p50Ms` and
`p95Ms` describe the `202` answers. `lastResponseMs` is the time to the last `202`. `reserveMs` is
the time until a poll running alongside the send first sees every order out of `PENDING`. The gap
between the two runs from the last answer until that poll sees the whole batch done. The poll reads
again 10 ms after each read that still finds a `PENDING` order. `m3-stopped` parks 10
events with the worker stopped. `m3-resumed` drains them after the restart. `drainMs` starts at the
moment the worker process is spawned and includes the Nest boot. `m4` races 30 orders for 20
units. Compare the lines with your predictions.

## 4. Read the numbers

The ranges below come from 5 runs of the script, 15 batches of 60 orders.

| Metric                       | Range                                     |
| ---------------------------- | ----------------------------------------- |
| p50 of the `202` answers     | 16.3 – 27.1 ms                            |
| p95 of the `202` answers     | 22.0 – 44.5 ms                            |
| `lastResponseMs`             | 268 – 442 ms                              |
| `reserveMs`                  | 392 – 607 ms                              |
| `drainMs`, stopped → resumed | 2709 – 3323 ms                            |
| M4 outcome                   | 20 `RESERVED`, 10 `OUT_OF_STOCK`, stock 0 |

12 of the 15 batches have a p50 between 16.3 and 20.9 ms. The three other batches, all first rounds
of their run, sit between 24.5 and 27.1 ms. Ten of the 15 batches have a p95 between 22.0 and
27.3 ms. The five other batches reach 31.1 – 44.5 ms.

Measured on an AMD Ryzen 5 7535HS (6 cores, 12 threads), Windows 11, Node.js 24.18.0 on Windows,
Postgres 18.6 and RabbitMQ 4.3.7 in Docker Desktop with WSL2, amqplib 2.2.0, autocannon 8.0.0.
Other applications were running. Absolute numbers differ between machines.

**Measured.** The `202` answers come back in tens of milliseconds. The request waits for the insert
and the broker confirm only. The stock deduction runs in the worker. In each batch, `reserveMs`
sat 107 – 177 ms above `lastResponseMs`. That gap runs from the last `202` until the poll saw every
order out of `PENDING`. The stopped worker kept all 10
orders `PENDING` with 10 messages parked in the queue, and the restarted worker drained them in
`drainMs`, boot included. All five contested batches ended 20 `RESERVED`, 10 `OUT_OF_STOCK`,
stock 0.

**From the code or docs, not measured.**

- The `202` arrives after the row and the confirm.
  [OrdersService.accept](https://github.com/chaugiakhang193/ShopFlow/blob/day03-done/apps/order-service/src/orders/orders.service.ts#L55-L93)
  awaits the `PENDING` insert and then awaits the publish, and
  [publishEvent](https://github.com/chaugiakhang193/ShopFlow/blob/day03-done/libs/messaging/src/publish.ts#L20-L41)
  resolves only when the broker confirms that message.
- A stopped worker parks its events. The queue is declared with
  [`x-queue-type: quorum`](https://github.com/chaugiakhang193/ShopFlow/blob/day03-done/libs/messaging/src/topology.ts#L23-L26),
  a queue type the [RabbitMQ 4.3 docs](https://www.rabbitmq.com/docs/4.3/quorum-queues) describe as
  "a durable, replicated queue based on the Raft consensus algorithm". The lesson's stack runs one
  broker node, and the queue has a single member there. The parked messages live in the broker, and
  the worker process holds none of them.
- Both apps declare the same topology at boot
  ([assertTopology](https://github.com/chaugiakhang193/ShopFlow/blob/day03-done/libs/messaging/src/topology.ts#L17-L32)).
  A message published while no queue is bound would be lost. The
  [RabbitMQ 4.3 publisher guide](https://www.rabbitmq.com/docs/4.3/publishers) says "the message is
  discarded or republished to an alternate exchange".
- Deliveries overlap. amqplib v2.2.0 hands each delivery to the consume callback with a plain
  synchronous call and does not await it
  ([dispatchMessage](https://github.com/amqp-node/amqplib/blob/v2.2.0/lib/channel.js#L451-L460)), and
  the worker's consumer starts an async handler per message
  ([consumeEvent](https://github.com/chaugiakhang193/ShopFlow/blob/day03-done/libs/messaging/src/consume.ts#L29-L39))
  without waiting for the previous one. Reservations run concurrently, and they can complete in a
  different order than they were delivered.
- The conditional UPDATE refuses to go below zero.
  [InventoryRepository.reserve](https://github.com/chaugiakhang193/ShopFlow/blob/day03-done/apps/inventory-worker/src/inventory/inventory.repository.ts#L44-L52)
  deducts only `WHERE sku = $1 AND available >= $2`. Under Postgres 18's READ COMMITTED, an UPDATE
  that waited for a concurrent transaction on the same row re-checks its condition. The
  [PostgreSQL 18 docs](https://www.postgresql.org/docs/18/transaction-iso.html) say "The search
  condition of the command (the WHERE clause) is re-evaluated". Two deliveries racing for the last
  unit cannot both take it.
- `noAck: true`
  ([consumeEvent](https://github.com/chaugiakhang193/ShopFlow/blob/day03-done/libs/messaging/src/consume.ts#L38))
  tells the broker the delivery is done the moment it is sent. The
  [RabbitMQ 4.3 confirms guide](https://www.rabbitmq.com/docs/4.3/confirms) says "a message is
  considered to be successfully delivered immediately after it is sent". A worker that dies between
  the delivery and the end of its handler loses that message. Nothing in this lesson measures the
  loss. Acking after the work is the next lesson's change.

The script itself:

1. [sendOrders](https://github.com/chaugiakhang193/ShopFlow/blob/day03-done/scripts/measure-orders.mjs#L186-L220)
   counts the status code of every response, keeps the latency of `202` responses only, and stamps
   `lastResponseMs` on the last response.
2. [percentile](https://github.com/chaugiakhang193/ShopFlow/blob/day03-done/scripts/measure-orders.mjs#L253-L255)
   computes nearest-rank percentiles from those samples.
3. [reserveBatch](https://github.com/chaugiakhang193/ShopFlow/blob/day03-done/scripts/measure-orders.mjs#L283-L327)
   warms up, sends 60 orders, and polls
   [waitUntilDrained](https://github.com/chaugiakhang193/ShopFlow/blob/day03-done/scripts/measure-orders.mjs#L261-L275)
   alongside the send. `reserveMs` is stamped when the poll first sees zero `PENDING` orders.
4. [stoppedBatch](https://github.com/chaugiakhang193/ShopFlow/blob/day03-done/scripts/measure-orders.mjs#L331-L356)
   counts the parked messages through a passive `checkQueue` on a short-lived connection that never
   consumes.
5. [resumedBatch](https://github.com/chaugiakhang193/ShopFlow/blob/day03-done/scripts/measure-orders.mjs#L361-L377)
   waits for the drain and reports `drainMs` from the moment the worker was spawned.
6. [contestedBatch](https://github.com/chaugiakhang193/ShopFlow/blob/day03-done/scripts/measure-orders.mjs#L381-L405)
   sends 30 orders at a 20-unit SKU and asserts the exact 20/10 split and zero remaining stock.

**Check your understanding.** The worker is stopped and 10 orders arrive. What do the 10 `GET`
answers show, and what does the queue depth become?

<details>
<summary>Answer</summary>

All 10 read back as `PENDING`, and the queue depth is 10. Restarting the worker reserves all 10 and
empties the queue, like the `m3-stopped` and `m3-resumed` lines show.

</details>

## 5. Known limits

- The order row and its event are written in two steps. `OrdersService.accept` inserts first and
  publishes second. A publish failure answers `503 ORDER_EVENT_NOT_PUBLISHED` with the `orderId`.
  If the event never reached the queue, the order stays `PENDING` with nothing to move it. A
  process dying between the two steps leaves the same hole. This lesson leaves it in place. A later
  lesson covers the transactional outbox.
- The end-to-end suites purge `inventory-worker.order-created`. The order-service suite purges it
  before its tests, and the messaging-library suite purges it after its tests. Events parked for a
  stopped-worker demo would be deleted by a test run against the same broker. The lesson uses its own Compose project and
  ports to keep the two apart.
- At `day03-done`, a broker connection that drops mid-run is logged once and the process exits
  ([onConnectionLoss](https://github.com/chaugiakhang193/ShopFlow/blob/day03-done/libs/messaging/src/rabbit.ts#L37-L53)).
  Nothing reconnects. A supervisor that restarts the process is outside this lesson. On `main` the order
  service connects again, and the workers still exit
  ([When RabbitMQ is down or blocks publishers](../../README.md#when-rabbitmq-is-down-or-blocks-publishers)).

Stop the lesson's stack from the lesson checkout:

```bash
docker compose -p shopflow-day03 down
```

The lesson volume is kept for repeat runs. Remove the worktree when the lesson is done:

```bash
git worktree remove ../shopflow-day03
```
