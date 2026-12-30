# Day 04 — Acknowledging after the work, prefetch, and a payment worker

Day 03 consumed events with `noAck: true` and wrote down that a worker dying mid-handler loses its
message. The loss was never measured. Day 04 acknowledges a delivery after its handler finished,
limits how many deliveries a worker holds with a prefetch, and adds a `payment-worker`. The new
worker consumes `inventory.reserved` events, runs a simulated charge, and moves the order to
`CONFIRMED` or `PAYMENT_FAILED`. This lesson measures:

1. What happens to the orders when the payment worker is killed while it holds 10 unacknowledged
   messages. How many orders are lost, and how many charges run twice.
2. How long 200 parked messages take to drain at prefetch 1, 10 and 50.
3. Where an order ends up on the full path, read back through `GET /orders/:id`.

| Checkpoint                                                                             | What runs                                                                                                           |
| -------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| [Start at `day04-start`](https://github.com/chaugiakhang193/ShopFlow/tree/day04-start) | `inventory-worker` consumes with `noAck`, there is no payment step, and the script measures four scenarios.         |
| [Answer at `day04-done`](https://github.com/chaugiakhang193/ShopFlow/tree/day04-done)  | Both workers ack after the handler under a prefetch, `payment-worker` settles orders, and a second script kills it. |

## 1. What changed between the checkpoints

Compare the two checkpoints without running the start one:

```bash
git diff --stat day04-start day04-done
```

```text
 .env.example                                       |   5 +
 README.md                                          |  21 +-
 .../src/inventory/order-created.consumer.ts        |  60 ++-
 apps/inventory-worker/test/inventory.e2e-spec.ts   | 108 +++++-
 apps/payment-worker/src/app.module.ts              |  20 +
 apps/payment-worker/src/main.ts                    |  27 ++
 ...
 30 files changed, 1900 insertions(+), 336 deletions(-)
```

The messaging library gains acknowledgements and a prefetch setting. The contracts library gains the
`inventory.reserved` event, delivered through a second queue named `payment-worker.inventory-reserved`.
`apps/payment-worker` is a new app. The measurement script splits into a shared helper file and two
scripts, one of which is new. The order service source does not change.

## 2. Run the answer commit by hand

Use Bash (Git Bash on Windows), Node.js 24.11 or later, Docker with Compose v2 support, and `curl`.
The lesson uses the same ports as the Day 03 lesson. If that stack is still up, stop it first from
its checkout:

```bash
docker compose -p shopflow-day03 down
```

From the root of the ShopFlow clone, make a separate checkout for the lesson. It keeps this guide
available in the original checkout.

```bash
git worktree add --detach ../shopflow-day04 day04-done
cd ../shopflow-day04
cp .env.example .env
sed -i.bak -e 's/^POSTGRES_PORT=5437$/POSTGRES_PORT=15437/' \
  -e 's/^RABBITMQ_PORT=5674$/RABBITMQ_PORT=15675/' \
  -e 's/^RABBITMQ_UI_PORT=15674$/RABBITMQ_UI_PORT=15676/' \
  -e 's/^ORDER_SERVICE_PORT=3010$/ORDER_SERVICE_PORT=13010/' .env
docker compose -p shopflow-day04 up -d --wait
npm ci
npm run build
npm run db:migrate
npm run start:prod
```

The lesson uses ports `15437` (Postgres), `15675` and `15676` (RabbitMQ and its UI), and `13010`
(order-service), with its own Compose project and volumes. The repository's dev stack on its default
ports is not touched. `.env` carries four new variables, `INVENTORY_PREFETCH`, `PAYMENT_PREFETCH`,
`PAYMENT_DELAY_MS` and `PAYMENT_FAIL`. The terminals below all read the same `.env`.

Open a second, a third and a fourth terminal at the root of the original clone. Each one moves into
the lesson checkout first. In the second terminal, start the inventory worker:

```bash
cd ../shopflow-day04
npm run start:worker:prod
```

In the third terminal, start the payment worker:

```bash
cd ../shopflow-day04
npm run start:payment:prod
```

Send one order in the fourth terminal. The response goes into `RESPONSE`, and the next command reads
its `Location` header from there:

```bash
cd ../shopflow-day04
RESPONSE=$(curl -s -i -X POST http://127.0.0.1:13010/orders \
  -H "Content-Type: application/json" \
  -H "x-request-id: day04-order" \
  -d '{"sku":"MUG-01","quantity":1}')
printf '%s\n' "$RESPONSE"
```

It prints `202 Accepted` with a `Location` header and a body that says `PENDING` (other headers left
out):

```text
HTTP/1.1 202 Accepted
x-request-id: day04-order
Location: /orders/f7c446...

{"id":"f7c446...","sku":"MUG-01","quantity":1,"status":"PENDING"}
```

The seed SKU ships with 10 units. Read the order back:

```bash
LOCATION=$(printf '%s\n' "$RESPONSE" | tr -d '\r' | sed -n 's/^[Ll]ocation: //p')
curl -s "http://127.0.0.1:13010$LOCATION"; echo
```

```text
{"id":"f7c446...","sku":"MUG-01","quantity":1,"status":"CONFIRMED"}
```

A read that lands before the workers have finished still shows `PENDING` or `RESERVED`. Run the
`curl` again. The payment step takes about 150 ms by default.

The order passed through two workers. The four log lines below come from the app terminal and the two
worker terminals, labelled by process, with `level` and `time` left out. Each publisher logs the id
of the event it sends, and the next worker logs that id as its request id. The lines match pairwise
by that id:

```text
order-service     {"service":"order-service","reqId":"day04-order","op":"orders.publish","phase":"start","params":{"orderId":"f7c446...","eventId":"500b5c..."},"msg":"orders.publish start"}
inventory-worker  {"service":"inventory-worker","reqId":"500b5c...","op":"inventory.reserve","phase":"start","params":{"orderId":"f7c446...","sku":"MUG-01","quantity":1},"msg":"inventory.reserve start"}
inventory-worker  {"service":"inventory-worker","reqId":"500b5c...","op":"inventory.publish-reserved","phase":"start","params":{"orderId":"f7c446...","eventId":"04b95d..."},"msg":"inventory.publish-reserved start"}
payment-worker    {"service":"payment-worker","reqId":"04b95d...","op":"payment.charge","phase":"start","params":{"orderId":"f7c446..."},"msg":"payment.charge start"}
```

Stop the payment worker with Ctrl+C in the third terminal and send three orders. The loop keeps each
`Location` in the `STOPPED` array:

```bash
STOPPED=()
for n in 1 2 3; do
  HEADERS=$(curl -s -D - -o /dev/null -X POST http://127.0.0.1:13010/orders \
    -H "Content-Type: application/json" -H "x-request-id: day04-stopped-$n" \
    -d '{"sku":"MUG-01","quantity":1}' | tr -d '\r')
  printf '%s\n' "$HEADERS" | grep -iE '^(HTTP|Location)'
  STOPPED+=("$(printf '%s\n' "$HEADERS" | sed -n 's/^[Ll]ocation: //p')")
done
```

```text
HTTP/1.1 202 Accepted
Location: /orders/b378ca...
HTTP/1.1 202 Accepted
Location: /orders/fa6814...
HTTP/1.1 202 Accepted
Location: /orders/1dd774...
```

Read the three orders back:

```bash
for loc in "${STOPPED[@]}"; do curl -s "http://127.0.0.1:13010$loc"; echo; done
```

The first line reads:

```text
{"id":"b378ca...","sku":"MUG-01","quantity":1,"status":"RESERVED"}
```

All three stop at `RESERVED`. The inventory worker still runs, and the events for the payment step sit
in their queue. The broker's statistics can trail the queue by a few seconds. Run the command twice
and trust the number when both runs agree:

```bash
docker compose -p shopflow-day04 exec rabbitmq rabbitmqctl -q list_queues name type messages
```

```text
name                               type    messages
payment-worker.inventory-reserved  quorum  3
inventory-worker.order-created     quorum  0
```

Start the payment worker again in the third terminal with `npm run start:payment:prod`. Run the same
read loop and the `list_queues` command again, and repeat the loop while any order still shows
`RESERVED`. The three orders read back as `CONFIRMED`, and the queue is empty again:

```text
{"id":"b378ca...","sku":"MUG-01","quantity":1,"status":"CONFIRMED"}
{"id":"fa6814...","sku":"MUG-01","quantity":1,"status":"CONFIRMED"}
{"id":"1dd774...","sku":"MUG-01","quantity":1,"status":"CONFIRMED"}
```

```text
name                               type    messages
payment-worker.inventory-reserved  quorum  0
inventory-worker.order-created     quorum  0
```

MUG-01 started with 10 units and four orders have taken four. The stock numbers here assume a fresh
lesson volume. Check the stock with a psql one-liner against the lesson's Postgres:

```bash
docker compose -p shopflow-day04 exec postgres psql -U shopflow -d shopflow -t -c \
  "SELECT available FROM stock_items WHERE sku = 'MUG-01';"
# 6
```

Next a declined payment. Stop the payment worker with Ctrl+C in the third terminal and start it with
the failure switch set in front of the command:

```bash
PAYMENT_FAIL=true npm run start:payment:prod
```

`.env` still says `PAYMENT_FAIL=false`. The variable on the command line wins, which the run below
shows. Send an order for 2 units in the fourth terminal and read it back:

```bash
HEADERS=$(curl -s -D - -o /dev/null -X POST http://127.0.0.1:13010/orders \
  -H "Content-Type: application/json" -H "x-request-id: day04-decline" \
  -d '{"sku":"MUG-01","quantity":2}' | tr -d '\r')
printf '%s\n' "$HEADERS" | grep -iE '^(HTTP|Location)'
# HTTP/1.1 202 Accepted
# Location: /orders/cd1bb5...

LOCATION=$(printf '%s\n' "$HEADERS" | sed -n 's/^[Ll]ocation: //p')
curl -s "http://127.0.0.1:13010$LOCATION"; echo
# {"id":"cd1bb5...","sku":"MUG-01","quantity":2,"status":"PAYMENT_FAILED"}
```

Repeat the last `curl` while it shows `PENDING` or `RESERVED`. The payment worker logs the decline
and the settlement that followed (`time`, `ms`, `params` and `stack` left out):

```text
payment-worker  {"level":50,"service":"payment-worker","reqId":"81c01c...","op":"payment.charge","phase":"error","err":{"name":"SimulatedPaymentError","message":"simulated payment declined for order cd1bb5..."}}
payment-worker  {"level":30,"service":"payment-worker","outcome":"declined","reqId":"81c01c...","op":"payment.settle","phase":"end","msg":"payment.settle done"}
```

Check the stock again with the same psql command. It reads `6`, the value from before the order. The
order took 2 units in the reservation, and the declined settlement gave them back.

Stop the payment worker with Ctrl+C. The `PAYMENT_FAIL` variable went away with that process.

This lesson does not kill a worker by hand. The measurement script does it, because the interesting
number needs a kill that lands while charges are running. Before measuring, write down three
predictions:

- how many orders are lost, and how many charges run twice, when the payment worker is killed
  while it holds 10 unacknowledged messages at a 300 ms charge delay;
- how long the payment worker needs to drain 200 parked messages at a 50 ms charge delay with
  prefetch 1, 10 and 50;
- the p50 of the `202` answers for 60 orders over 4 connections, compared with Day 03.

## 3. Run the measurement scripts

Stop the app and both workers with Ctrl+C in the first three terminals. The scripts start their own
processes from `dist/`. A worker left running would consume events and break the queue checks. Then
run:

```bash
npm run measure:orders
```

The script takes about 30 to 35 seconds and prints 6 JSON lines. Three lines are batches of 60
orders. The next two are the stopped-worker batch and the resumed-worker batch, and the last one is
the contested SKU. Every batch orders from its own `BENCH-` SKU, and the script deletes those SKUs
before it exits. One run printed:

```text
{"round":1,"connections":4,"amount":60,"http":{"202":60},"confirmed":60,"paymentFailed":0,"p50Ms":20.7691,"p95Ms":25.7585,"lastResponseMs":330,"reserveMs":539}
{"round":2,"connections":4,"amount":60,"http":{"202":60},"confirmed":60,"paymentFailed":0,"p50Ms":17.7363,"p95Ms":24.1697,"lastResponseMs":287,"reserveMs":468}
{"round":3,"connections":4,"amount":60,"http":{"202":60},"confirmed":60,"paymentFailed":0,"p50Ms":17.6332,"p95Ms":23.6311,"lastResponseMs":279,"reserveMs":433}
{"run":"m3-stopped","connections":4,"amount":10,"http":{"202":10},"pending":10,"orderQueueDepth":10,"paymentQueueDepth":0,"sku":"BENCH-5708DEF4529B4CC19BC9B17E"}
{"run":"m3-resumed","connections":4,"amount":10,"confirmed":10,"paymentFailed":0,"orderQueueDepth":0,"paymentQueueDepth":0,"drainMs":3246}
{"run":"m4","connections":4,"amount":30,"http":{"202":30},"settled":20,"outOfStock":10,"stockAfter":0}
```

Three fields are new since Day 03. `confirmed` and `paymentFailed` count the orders of the batch by
their final status. `orderQueueDepth` and `paymentQueueDepth` are the message counts of the two
queues, read with a passive declare that never consumes. The stopped-worker batch stops the
inventory worker. The order queue then holds the 10 events and the payment queue holds none. In the
`m4` line, `settled` counts the orders that ended `CONFIRMED`. `reserveMs` still ends when the poll
sees no `PENDING` order, and `drainMs` of `m3-resumed` still starts when the worker process is
spawned. It now ends when every order is out of `RESERVED` too. The number includes the Nest boot and
the payment settlements.

Then run the second script:

```bash
npm run measure:workers
```

It takes about 55 to 65 seconds and prints 4 JSON lines. The first is the kill batch, and the next
three drain 200 parked events at prefetch 1, 10 and 50. One run printed:

```text
{"run":"m5","connections":4,"amount":30,"confirmed":30,"lost":0,"reservedAtKill":10,"chargeStarts":40,"duplicateCharges":10,"paymentQueueDepth":0}
{"run":"m6","connections":4,"prefetch":1,"amount":200,"confirmed":200,"paymentQueueDepth":0,"drainMs":15430}
{"run":"m6","connections":4,"prefetch":10,"amount":200,"confirmed":200,"paymentQueueDepth":0,"drainMs":1556}
{"run":"m6","connections":4,"prefetch":50,"amount":200,"confirmed":200,"paymentQueueDepth":0,"drainMs":662}
```

The kill batch runs the payment worker with a 300 ms charge delay and prefetch 10, sends 30 orders,
waits until at least one order is `CONFIRMED` and at least one is still `RESERVED`, and ends the
worker with `SIGKILL`. A new payment worker then settles the rest. `reservedAtKill` is the number of
orders still `RESERVED` at that poll. `lost` is `amount` minus the orders that ended `CONFIRMED`.
`chargeStarts` counts the `payment.charge` start lines in the logs of both payment worker runs, and
`duplicateCharges` is that count minus 30. The script asserts that the payment queue is empty and the
stock is 0 before it prints the line.

Each `m6` round parks 200 reserved orders in the payment queue with the payment worker stopped, then
starts a payment worker with a 50 ms charge delay and the round's prefetch. `drainMs` starts at the
worker's "consuming" log line, which leaves the Nest boot out. This differs from the `drainMs` of
`m3-resumed`, which starts at spawn. Compare the lines with your predictions.

## 4. Read the numbers

The ranges below come from 5 runs of each script. `measure:orders` ran 15 batches of 60 orders.

| Metric                                 | Range                                      |
| -------------------------------------- | ------------------------------------------ |
| p50 of the `202` answers               | 17.4 – 21.8 ms                             |
| p95 of the `202` answers               | 20.4 – 28.3 ms                             |
| `lastResponseMs`                       | 271 – 338 ms                               |
| `reserveMs`                            | 429 – 561 ms                               |
| `drainMs`, inventory worker stopped    | 2612 – 3246 ms                             |
| M4 outcome                             | 20 `CONFIRMED`, 10 `OUT_OF_STOCK`, stock 0 |
| M5 `confirmed` / `lost`                | 30 / 0 in all 5 runs                       |
| M5 `reservedAtKill`                    | 10 in all 5 runs                           |
| M5 `chargeStarts` / `duplicateCharges` | 40 / 10 in all 5 runs                      |
| M6 `drainMs`, prefetch 1 / 10 / 50     | 15262 – 15783 / 1556 – 1614 / 466 – 662 ms |

Measured on an AMD Ryzen 5 7535HS (6 cores, 12 threads), Windows 11, Node.js 24.18.0 on Windows,
Postgres 18.6 and RabbitMQ 4.3.7 in Docker Desktop with WSL2, amqplib 2.2.0, autocannon 8.0.0.
Other applications were running. Absolute numbers differ between machines.

**Measured.** The killed payment worker lost no order. Every one of the 5 runs ended with all 30
orders `CONFIRMED` and the payment queue empty. In each run 10 charges ran twice, equal to the
prefetch, and `reservedAtKill` read 10 as well. The drain time followed
the prefetch. 200 messages took 15.3 – 15.8 s at prefetch 1, 1.6 s at prefetch 10 and under 0.7 s at
prefetch 50. At a 50 ms delay and one message at a time, 200 charges alone need 10 s. The measured
time is about 77 ms per order, which leaves roughly 27 ms outside the charge. The script does not
time that part. The settle transaction and the ack round trip fall in that gap. The `202`
answers stayed in the range of Day 03 (16.3 – 27.1 ms). The order service source is the same at both
checkpoints. The contested SKU ended 20 `CONFIRMED`, 10 `OUT_OF_STOCK`, stock 0 in all five runs.

**From the code or docs, not measured.**

- An ack follows the handler, and a handler that throws is rejected without requeue.
  [consumeEvent](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/libs/messaging/src/consume.ts#L26-L56)
  registers the consumer with `noAck: false`, and
  [run](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/libs/messaging/src/consume.ts#L58-L98)
  acks after `await handler(envelope)`. For a broken envelope or a throwing handler it calls
  [rejectDelivery](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/libs/messaging/src/consume.ts#L118-L131).
  That function sends `nack(message, false, false)`. A delivery left unacked is the one a dying
  worker held.
- A closed channel makes the ack or nack throw, and the library logs a warning instead.
  [confirmDelivery](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/libs/messaging/src/consume.ts#L104-L117)
  and `rejectDelivery` catch the error. amqplib v2.2.0 replaces the send methods of a closed channel
  with a function that throws `IllegalOperationError`
  ([invalidOp](https://github.com/amqp-node/amqplib/blob/v2.2.0/lib/channel.js#L336-L343)).
- A delivery without an ack returns to the queue when its channel or connection closes. The
  [RabbitMQ 4.3 confirms guide](https://www.rabbitmq.com/docs/4.3/confirms#automatic-requeueing) says
  "any delivery (message) that was not acked is automatically requeued". That is the path of the 10
  deliveries in M5. The restarted worker received them again, and charged again.
- `prefetch` limits the unacknowledged deliveries of each consumer. amqplib v2.2.0 sends
  `basic.qos` with `global` false unless the caller passes it
  ([Args.prefetch](https://github.com/amqp-node/amqplib/blob/v2.2.0/lib/api_args.js#L281-L285),
  [qos](https://github.com/amqp-node/amqplib/blob/v2.2.0/lib/channel_model.js#L206-L208)). The
  [RabbitMQ 4.3 prefetch guide](https://www.rabbitmq.com/docs/4.3/consumer-prefetch#overview)
  describes the count as "applied separately to each new consumer on the channel". The consume
  callback does not await the handler
  ([consumeEvent](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/libs/messaging/src/consume.ts#L42-L50)).
  The prefetch is therefore also the ceiling of handlers running at once.
- The default prefetch of 10 equals the default Postgres pool size.
  [readPrefetch](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/libs/messaging/src/prefetch.ts#L12-L31)
  defaults to 10. TypeORM 1.1.2 passes `max: options.poolSize` to the driver
  ([PostgresDriver](https://github.com/typeorm/typeorm/blob/1.1.2/packages/typeorm/src/driver/postgres/PostgresDriver.ts#L1756)),
  the repository sets no `poolSize`, and pg-pool 3.14.0 falls back to 10
  ([index.js](https://github.com/brianc/node-postgres/blob/pg-pool@3.14.0/packages/pg-pool/index.js#L89)).
  A worker with a prefetch above 10 can have more handlers waiting for a connection than the pool
  holds.
- The inventory worker publishes after its transaction commits and acks after the publish confirm.
  [reserve](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/apps/inventory-worker/src/inventory/order-created.consumer.ts#L76-L100)
  runs the reservation, publishes `inventory.reserved` only for a `reserved` outcome, and the
  publish goes out on its own confirm channel
  ([publishReserved](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/apps/inventory-worker/src/inventory/order-created.consumer.ts#L102-L109)).
  A delivery that returns later finds the order no longer `PENDING` and skips without publishing
  again
  ([InventoryRepository.reserve](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/apps/inventory-worker/src/inventory/inventory.repository.ts#L26-L67)).
- The payment worker charges outside the transaction and settles with a conditional UPDATE.
  [settle](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/apps/payment-worker/src/payment/inventory-reserved.consumer.ts#L72-L104)
  runs the charge before it opens the settlement, and
  [PaymentRepository.settle](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/apps/payment-worker/src/payment/payment.repository.ts#L24-L55)
  updates `WHERE status = 'RESERVED'`. A decline returns the stock in the same transaction, and only
  when that UPDATE matched a row. A delivery that comes back after its settlement committed still
  charges again, because the charge runs first. The settlement then finds no `RESERVED` row and does
  nothing. The deliveries held at the kill cannot exceed the prefetch, and that bounds the duplicate
  charges of one kill.
- A throwing handler loses its message. The queues are declared with no dead-letter setup
  ([topology](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/libs/messaging/src/topology.ts#L26-L43)).
  The confirms guide says that a rejected message with `requeue` false is routed to a dead letter
  exchange if one exists, "otherwise it will be discarded." The
  [RabbitMQ 4.3 quorum queue guide](https://www.rabbitmq.com/docs/4.3/quorum-queues#poison-message-handling)
  adds a limit for messages that return to the queue repeatedly. It says "Starting with RabbitMQ 4.0,
  the delivery limit for quorum queues defaults to 20." A message returned more often than the limit
  is dropped, or dead-lettered when a dead letter exchange is set.
- `PAYMENT_FAIL=true` on the command line beats `.env`. `ConfigModule.forRoot` loads `.env` and then
  assigns only the keys that are missing from `process.env` unless `override` is set
  ([assignVariablesToProcess](https://github.com/nestjs/config/blob/12.0.1/lib/config.module.ts#L221-L240)
  in `@nestjs/config` 12.0.1). The run above confirms it.

The scripts:

1. [sendOrders](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/scripts/measure-lib.mjs#L217-L251)
   counts the status code of every response and keeps the latency of `202` responses only. It now
   lives in the shared helper file.
2. [reserveBatch](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/scripts/measure-orders.mjs#L58-L105)
   warms up, sends 60 orders, and times the drain. Its poll ends once the payment worker has settled
   the batch.
3. [stoppedBatch](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/scripts/measure-orders.mjs#L111-L145)
   parks 10 events with the inventory worker stopped.
   [resumedBatch](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/scripts/measure-orders.mjs#L150-L172)
   waits for both queues to empty and reports `drainMs` from the spawn of the worker.
   [contestedBatch](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/scripts/measure-orders.mjs#L177-L205)
   races 30 orders for 20 units.
4. [waitUntilSettled](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/scripts/measure-lib.mjs#L307-L325)
   polls until no order of the batch is `PENDING` or `RESERVED`.
5. [killedBatch](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/scripts/measure-workers.mjs#L101-L152)
   is the M5 scenario. It ends the first worker with
   [killHard](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/scripts/measure-lib.mjs#L120-L125)
   and counts the charge start lines with
   [countChargeStarts](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/scripts/measure-workers.mjs#L91-L96).
6. [prefetchRound](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/scripts/measure-workers.mjs#L157-L200)
   is one M6 round. It parks the events first, starts the worker, and times the drain from the
   "consuming" line.

**Check your understanding.** The payment worker runs with prefetch 10 and a 300 ms charge delay. It
dies while it holds 10 unacknowledged messages. How many orders are lost, how many charges can run
twice at most, and why can the count not exceed 10?

<details>
<summary>Answer</summary>

No order is lost. The broker returns the 10 unacknowledged deliveries to the queue, and the restarted
worker handles them again. At most 10 charges run twice. The worker holds at most 10 deliveries without
an ack, because the prefetch caps them. Each of those can have started its charge before the kill,
and each is charged again on redelivery. The M5 lines show it with `duplicateCharges` of 10.

</details>

## 5. Known limits

- A redelivery after the charge ran charges the order again. M5 measures it at 10 duplicate charges per
  kill. A later lesson makes the payment consumer idempotent.
- The inventory worker commits `RESERVED` first and publishes second. A failed publish makes the
  handler throw, the library rejects the delivery without requeue, and the order stays `RESERVED` with
  no event to move it. A process dying between the two steps leaves the same hole. The order service
  from Day 03 has the same gap between its insert and its publish. A later lesson covers the
  transactional outbox.
- A handler that fails, for example on a database outage, loses its message. The library rejects the
  delivery and nothing retries it. A later lesson adds a delayed retry and a dead-letter queue.
- Shutdown closes the channel first and does not wait for running handlers
  ([onApplicationShutdown](https://github.com/chaugiakhang193/ShopFlow/blob/day04-done/apps/payment-worker/src/payment/inventory-reserved.consumer.ts#L106-L116)).
  A message still in its handler is delivered again to the next run.
- On Windows, `child.kill()` ends a child process "forcefully and abruptly" for `SIGTERM` and
  `SIGKILL` alike
  ([Node.js v24 docs](https://nodejs.org/docs/latest-v24.x/api/child_process.html#subprocesskillsignal)).
  The scripts stop workers that way. The stopped-worker batch measures a worker that was ended
  abruptly, and no graceful shutdown ran.
- The end-to-end suites purge queues. The inventory-worker and payment-worker suites purge
  `payment-worker.inventory-reserved`, and the order-service and messaging-library suites purge
  `inventory-worker.order-created`. A parked event meant for a demo would disappear if a suite ran
  against the same broker. The measurement scripts check queue depths, and a stray message in either
  queue breaks those checks. The lesson uses its own Compose project and ports to keep them apart.
- At `day04-done`, a broker connection that drops mid-run ends the process, and nothing reconnects. On
  `main` the order service connects again, and the workers still exit
  ([When RabbitMQ is down or blocks publishers](../../README.md#when-rabbitmq-is-down-or-blocks-publishers)).

Stop the lesson's stack from the lesson checkout:

```bash
docker compose -p shopflow-day04 down
```

The lesson volume is kept for repeat runs. Remove the worktree when the lesson is done:

```bash
git worktree remove ../shopflow-day04
```
