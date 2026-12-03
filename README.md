# ShopFlow

A realtime order system built with NestJS, RabbitMQ, Redis, Socket.IO and Postgres, running on Docker Compose.

## What

ShopFlow takes an order over REST, hands the slow work (stock reservation, payment) to background workers through
RabbitMQ, and pushes every status change to the customer's browser over Socket.IO.

| Component | Role |
|---|---|
| `order-service` | REST API. Validates and stores the order, then publishes `OrderCreated` |
| `inventory-worker` | Reserves stock for each order and reports the result |
| `payment-worker` | Simulated payment provider with configurable latency and failure rate |
| `notification-gateway` | Socket.IO server. Authenticates clients and pushes order status to their room |

## Why

A synchronous checkout that reserves stock and charges the card inside one HTTP request is easy to write and hard to
keep fast. Every slow dependency adds to the response time, and a crash halfway leaves the order in an unknown state.
ShopFlow shows the event-driven alternative step by step, together with the problems it brings: duplicate messages,
retries, dead letters, overselling under load, and clients that miss updates while offline.

## Architecture

```
            HTTP                         OrderCreated
  client ----------> order-service --------------------> RabbitMQ
    ^                     |                              |       |
    |                     v                              v       v
    |                 Postgres                 inventory-worker  payment-worker
    |                                                |               |
    |                                                v               |
    |                                              Redis (Pro)       |
    |                                                                |
    |                         order status events                    |
    |                  RabbitMQ <------------------------------------+
    |                     |
    |    Socket.IO        v
    +------------- notification-gateway
```

## Status

Early development. `order-service` boots with a health check against Postgres and an event-driven
`POST /orders` that stores the order as `PENDING` and publishes an `OrderCreated` event to RabbitMQ before
answering `202 Accepted`. `inventory-worker` consumes the event, reserves the stock, and moves the order to
`RESERVED` or `OUT_OF_STOCK`. `payment-worker` consumes the resulting `inventory.reserved` events, charges a
simulated payment, and moves the order to `CONFIRMED` or `PAYMENT_FAILED` (declines return the stock).
`notification-gateway` consumes the status changes and pushes them over Socket.IO to a room per user, with
REST and the socket handshake both authenticated by user JWTs.

## Lessons

- [Day 01 — From a health check to checkout](docs/day01/README.md)
- [Day 02 — Measuring the synchronous checkout](docs/day02/README.md)
- [Day 03 — Moving stock reservation out of the request](docs/day03/README.md)
- [Day 04 — Acknowledging after the work, prefetch, and a payment worker](docs/day04/README.md)
- [Day 06 — Realtime order status with Socket.IO](docs/day06/README.md)

## Quickstart

Requirements: Docker with Compose v2, Node.js 24.11 or later.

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
# {"status":"ok","database":"up"}
```

In a fifth terminal:

```bash
npm run start:gateway
```

Open the demo page at http://127.0.0.1:3011 and connect with a development token to watch the user's order updates.

The first `db:migrate` run creates the `orders` and `stock_items` tables and seeds the SKU `MUG-01` with
10 units. Later runs apply nothing and exit.

### Placing an order

Issue a development token for `alice` and use it for both requests.

```bash
TOKEN=$(npm run --silent token -- alice)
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

A read that lands before the workers have finished still shows `PENDING`. With both workers running,
the same order reads back as `CONFIRMED` a moment later. Setting `PAYMENT_FAIL=true` in `.env` makes
the simulated payment decline every charge: the order ends `PAYMENT_FAILED` and the stock returns.

Ordering more than the remaining stock does not fail the request. The order is accepted, and the worker
marks it `OUT_OF_STOCK` while the stock stays untouched. An unknown SKU answers `404 SKU_NOT_FOUND`.
Stopping the inventory worker leaves orders `PENDING` with their events parked in the queue. Starting it
again delivers the parked events in order. Concurrent handling can finish the orders out of order.

The RabbitMQ management UI is at http://127.0.0.1:15674 (user and password from `.env`).
Stop the stack with `docker compose down`; add `-v` to drop the data volumes.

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
