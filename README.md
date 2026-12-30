# ShopFlow

[![CI](https://github.com/chaugiakhang193/ShopFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/chaugiakhang193/ShopFlow/actions/workflows/ci.yml)

A realtime order system built with NestJS, RabbitMQ, Socket.IO and Postgres. The four Node.js applications run on
the host, and Docker Compose provides Postgres and RabbitMQ.

## What

ShopFlow takes an order over REST, hands the slow work (stock reservation, payment) to background workers through
RabbitMQ, and sends `RESERVED`, `OUT_OF_STOCK`, `CONFIRMED` and `PAYMENT_FAILED` updates over Socket.IO to the
customer's connected clients on a best-effort basis.

| Component | Role |
|---|---|
| `order-service` | REST API. Validates and stores the order, then publishes `OrderCreated` |
| `inventory-worker` | Reserves stock for each order and reports the result |
| `payment-worker` | Simulated payment provider with configurable latency and forced declines |
| `notification-gateway` | Socket.IO server. Authenticates clients and pushes order status to their room |

## Why

A synchronous checkout that reserves stock and charges the card inside one HTTP request is easy to write and hard to
keep fast. Every slow dependency adds to the response time, and a crash halfway leaves the order in an unknown state.
ShopFlow shows the event-driven alternative step by step, together with the problems it brings: duplicate messages,
retries, dead letters, overselling under load, and clients that miss updates while offline.

## Architecture

Order processing:

```
client -- HTTP --> order-service -- order.created --> RabbitMQ
                        |                                |
                        v                                v
                    Postgres <------------------ inventory-worker
                        ^                                |
                        |                      inventory.reserved
                        |                                v
                        |                             RabbitMQ
                        |                                |
                        +------------------------ payment-worker
```

Live notifications:

```
inventory-worker -- order.status-changed --> RabbitMQ
payment-worker ---- order.status-changed -----^  |
                                                 v
                                        notification-gateway
                                                 |
                                              Socket.IO
                                                 v
                                               client
```

## Status

The free edition covers REST order creation and lookup, asynchronous reservation and simulated payment, and live
notifications through a single gateway instance. The public `GET /health` checks Postgres and reports the
state of the RabbitMQ connection. Both `/orders` routes and the Socket.IO handshake require user JWTs.

## Lessons

- [Day 01 — From a health check to checkout](docs/day01/README.md)
- [Day 02 — Measuring the synchronous checkout](docs/day02/README.md)
- [Day 03 — Moving stock reservation out of the request](docs/day03/README.md)
- [Day 04 — Acknowledging after the work, prefetch, and a payment worker](docs/day04/README.md)
- [Day 06 — Realtime order status with Socket.IO](docs/day06/README.md)

Day 05 covers failure handling in the Pro edition. The synchronous checkout baseline is available at the
[`day02-done`](https://github.com/chaugiakhang193/ShopFlow/tree/day02-done) checkpoint.

## Quickstart

Requirements: Docker with Compose v2, Node.js 24.11 or later. Run the commands in Bash or Git Bash on Windows,
from the repository root.

```bash
cp .env.example .env
node -e 'console.log(require("node:crypto").randomBytes(32).toString("hex"))'
```

Set `JWT_SECRET` in `.env` to the generated value before starting ShopFlow.

```bash
docker compose up -d --wait
npm ci
npm run build
npm run db:migrate
npm run start:dev
```

In another terminal:

```bash
npm run start:worker
```

In a third terminal:

```bash
npm run start:payment
```

In a fourth terminal:

```bash
curl http://127.0.0.1:3010/health
# {"status":"ok","database":"up","broker":"up"}
```

In a fifth terminal:

```bash
npm run start:gateway
```

The first `db:migrate` run creates the `orders` and `stock_items` tables and seeds the SKU `MUG-01` with
10 units. Later runs apply nothing and exit.

### Placing an order

Issue a development token for `alice` in the terminal used for curl:

```bash
TOKEN=$(npm run --silent token -- alice)
printf '%s\n' "$TOKEN"
```

Open the demo page at http://127.0.0.1:3011, paste that token and connect to watch Alice's order updates.
Use the same token in both HTTP requests.

```bash
curl -i -X POST http://127.0.0.1:3010/orders \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -H "x-request-id: demo-1" \
  -d '{"sku":"MUG-01","quantity":2}'
# HTTP/1.1 202 Accepted
# Location: /orders/<id>
# {"id":"...","sku":"MUG-01","quantity":2,"status":"PENDING"}
```

The request answers as soon as the order is stored and the `OrderCreated` event is confirmed by RabbitMQ.
It does not wait for the stock to move. The `Location` header points at the new order, and every response
carries an `x-request-id` header (or echoes the one you sent) that ties the answer to its log lines.

The workers process the order in the background. Read the result back through the `Location` URL:

```bash
ORDER_ID=paste-the-id-here
curl -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:3010/orders/$ORDER_ID"
# {"id":"...","sku":"MUG-01","quantity":2,"status":"CONFIRMED"}
```

A read before the workers have finished can show `PENDING` or `RESERVED`. With both workers running,
the same order reads back as `CONFIRMED` a moment later. Set `PAYMENT_FAIL=true` in `.env` and restart
the payment worker to decline every charge. The order ends `PAYMENT_FAILED` and the stock returns.

Ordering more than the remaining stock does not fail the request. The order is accepted, and the worker
marks it `OUT_OF_STOCK` while the stock stays untouched. An unknown SKU answers `404 SKU_NOT_FOUND`.
Stopping the inventory worker leaves orders `PENDING` with their events parked in the queue. Starting it
again delivers the parked events in order. Concurrent handling can finish the orders out of order.

### When Postgres refuses the connection at the start

The order service and both workers log `connecting to Postgres at <host>:<port>` before they connect. Every failed
attempt logs its reason, such as a refused connection or a wrong password. After ten attempts, about half a minute, the
application exits with status 1 and has to be started again.

### When RabbitMQ is down or blocks publishers

`order-service` keeps running without its broker, also when it starts first. It tries to connect again until it
succeeds, with at most ten seconds between two attempts, and declares the exchange and the queues on every new
connection. Until then:

| Request | Answer without a broker |
|---|---|
| `GET /orders/:id` | Works as usual |
| `POST /orders` | `503 BROKER_UNAVAILABLE`. Nothing is stored, and the client can send the order again |
| `GET /health` | `200` with `"status":"degraded"` and `"broker":"down"`. Only a Postgres failure answers `503` |

RabbitMQ blocks publishers while its node is low on memory or disk space. `order-service` then refuses orders in the
same way, and `GET /health` reports `"broker":"blocked"`. The order service and the workers log
`rabbit blocked publishing` and `rabbit unblocked publishing`. RabbitMQ tells a connection about the block only when
it publishes. The first order after the block started can wait up to five seconds for its confirm.

A worker that is stopped while RabbitMQ blocks it waits up to ten seconds for the block to end, and then exits. RabbitMQ
gives the deliveries that were still waiting for a confirm to the next run, at the latest when the block ends. If the
block goes on after the exit, RabbitMQ can also give back deliveries that the worker had finished, because it has not
read their acks.

An order whose event was on its way when the connection broke, or that got no confirm in time, answers
`503 ORDER_EVENT_NOT_PUBLISHED` with its `orderId`. That order is stored, and RabbitMQ may or may not have taken the
event. Read the order before sending it again. An order that stays `PENDING` while the workers run has lost its event.

The workers and the gateway exit with status 1 when they lose the broker, and have to be started again. Without it a
worker has nothing to do, and RabbitMQ gives the deliveries it held to the next run. A gateway that kept its sockets open
would miss updates without its clients noticing.

The RabbitMQ management UI is at http://127.0.0.1:15674 (user and password from `.env`).
Stop the four Node.js applications with Ctrl+C in their terminals, starting with the order service,
then the inventory worker, payment worker and gateway. Once the applications have exited, run
`docker compose down`. Add `-v` to drop the data volumes.

## Checks

```bash
npm run format:check
npm run lint
npm run typecheck
npm test
```

The end-to-end tests need Postgres and RabbitMQ from `docker compose up -d --wait`, a migrated database, and the
four applications stopped. The tests purge the worker queues and read messages from them, and a running worker
would take some of those messages first.

```bash
npm run test:e2e
```

GitHub Actions runs the same commands on every push to `main` and on every pull request.

## Known limits

- A committed order or reservation can lose its follow-up event if the process dies before publishing it, if the
  inventory worker is stopped while RabbitMQ blocks it, or if the matching RabbitMQ binding is removed while the
  applications are running. The order then stays `PENDING` or `RESERVED`.
- Orders are refused while RabbitMQ is down, because nothing here stores the event for later.
- A message whose handler fails is dropped without a retry. A message redelivered after the payment worker stops
  during a charge, or while RabbitMQ blocks it, runs that charge again.
- RabbitMQ drops a message for good when it came back to its queue more than 20 times because the worker died or lost the
  connection while it held the message. The order then stays `PENDING` or `RESERVED`. The worker logs a warning from the
  tenth return on. Stop it and fix the cause before the count reaches 20. The limit is the default of quorum queues since
  [RabbitMQ 4.0](https://www.rabbitmq.com/docs/4.3/quorum-queues#poison-message-handling).
- Consumers validate event envelopes and trust the events in the broker to contain the correct order data.
- Live notifications are best effort. Clients that miss updates can read the current status through `GET /orders/:id`.

## Free vs Pro

This repository is the free edition under the MIT license. A paid Pro edition extends the same codebase.

| Topic | Free | Pro |
|---|---|---|
| Project setup, synchronous baseline, RabbitMQ basics | Yes | Yes |
| Workers | ack, prefetch | + idempotent consumers, duplicate handling |
| Failure handling | — | Delayed retry, dead-letter queue, transactional outbox |
| Redis | — | Stock cache, lock against overselling |
| Socket.IO | Single instance, per-user rooms | + reconnect, replay of missed events |
| Scaling, operations, Kafka, deployment | — | Multiple gateway instances, Redis adapter, k6 load tests, metrics, deploy scripts |

## License

[MIT](LICENSE)
