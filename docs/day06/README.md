# Day 06 — Realtime order status with Socket.IO

In [Day 04](../day04/README.md), an accepted order starts at `PENDING`. A client polls `GET /orders/:id`
to find out when the workers finish. This lesson pushes committed status changes to the owner's
Socket.IO room. The REST API first needs a trusted user ID to assign each order to its owner.

| Checkpoint                                                                            | What runs                                                                                                                                      |
| ------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| [Start — `day06-start`](https://github.com/chaugiakhang193/ShopFlow/tree/day06-start) | REST without authentication. Poll for the order status.                                                                                        |
| [Answer — `day06-done`](https://github.com/chaugiakhang193/ShopFlow/tree/day06-done)  | JWTs on REST and the Socket.IO handshake, `user:<id>` rooms, `order.status-changed` events, the gateway and demo page, and `measure:realtime`. |

## 1. What changed between the checkpoints

```bash
git diff --stat day06-start day06-done
```

Selected lines from the output.

```text
 apps/notification-gateway/src/main.ts              |  41 ++
 .../src/notification/demo-page.controller.ts       |  70 ++++
 .../src/notification/order-status.consumer.ts      | 116 ++++++
 .../src/notification/order-status.gateway.ts       | 101 +++++
 .../src/orders/user-token.guard.ts                 |  64 +++
 libs/auth/src/verify-user-token.ts                 |  51 +++
 libs/contracts/src/order-status-changed.ts         |  29 ++
 scripts/issue-token.mjs                            |  44 +++
 scripts/measure-realtime.mjs                       | 439 +++++++++++++++++++++
 51 files changed, 3218 insertions(+), 121 deletions(-)
```

`libs/auth` verifies user JWTs and `npm run token` issues development tokens. A Bearer guard
protects both order routes and a migration adds nullable `orders.user_id`.
The workers publish `order.status-changed` after committing the status, with `RESERVED` confirmed
on a separate channel before the inventory worker publishes `inventory.reserved`.
The gateway authenticates sockets, binds a queue for status events and emits to the owner's room.
The demo and measurement script exercise this path.

## 2. Run the answer commit by hand

Keep the Day 04 Compose project stopped. This lesson uses the same four ports and adds gateway port 13011. Run the setup from the repository root, then open the terminals below in the lesson worktree.
Use Bash and the Docker CLI that can reach the local engine.

```bash
git worktree add --detach ../shopflow-day06 day06-done
cd ../shopflow-day06
cp .env.example .env
sed -i.bak \
  -e 's/^POSTGRES_PORT=.*/POSTGRES_PORT=15437/' \
  -e 's/^RABBITMQ_PORT=.*/RABBITMQ_PORT=15675/' \
  -e 's/^RABBITMQ_UI_PORT=.*/RABBITMQ_UI_PORT=15676/' \
  -e 's/^ORDER_SERVICE_PORT=.*/ORDER_SERVICE_PORT=13010/' \
  -e 's/^NOTIFICATION_GATEWAY_PORT=.*/NOTIFICATION_GATEWAY_PORT=13011/' .env
JWT_SECRET=$(node -e 'console.log(require("node:crypto").randomBytes(32).toString("hex"))')
sed -i "s/^JWT_SECRET=.*/JWT_SECRET=$JWT_SECRET/" .env

docker compose -p shopflow-day06 up -d --wait
npm ci
npm run build
npm run db:migrate
```

The migrations seed 10 units of `MUG-01` on a fresh database. Start the four services, one per
terminal in this order.

```bash
npm run start:prod
```

```bash
npm run start:worker:prod
```

```bash
npm run start:payment:prod
```

```bash
npm run start:gateway:prod
```

In the fifth terminal, issue tokens and start the listener in the background. Wait for both
`connected` lines before sending an order. The deliberately invalid token produces its own
`connect_error`.

```bash
ALICE_TOKEN=$(npm run --silent token -- alice)
BOB_TOKEN=$(npm run --silent token -- bob)
ALICE_TOKEN="$ALICE_TOKEN" BOB_TOKEN="$BOB_TOKEN" node --input-type=module <<'JS' &
import { io } from 'socket.io-client';

for (const [name, token] of [
  ['invalid', 'invalid-token'],
  ['alice', process.env.ALICE_TOKEN],
  ['bob', process.env.BOB_TOKEN],
]) {
  const socket = io('http://127.0.0.1:13011', {
    auth: { token },
    reconnection: name !== 'invalid',
  });
  socket.on('connect', () => console.log(name, 'connected'));
  socket.on('disconnect', () => console.log(name, 'disconnected'));
  socket.on('connect_error', (error) => console.log(name, 'connect_error', error.message));
  socket.on('order.status', (event) => console.log(name, 'order.status', JSON.stringify(event)));
}
JS
```

In the same terminal, send a POST without a token, then place an order as `alice`. Read it as `bob`
using the URL from `Location`.

```bash
BASE=http://127.0.0.1:13010
BODY='{"sku":"MUG-01","quantity":1}'
HEADERS=$(mktemp)

place_order() {
  curl -sS -D "$HEADERS" "$BASE/orders" \
    -H "Authorization: Bearer $ALICE_TOKEN" \
    -H 'Content-Type: application/json' -d "$BODY"
  printf '\n'
  tr -d '\r' < "$HEADERS" | awk 'NR == 1 || tolower($1) == "location:"'
  LOCATION=$(tr -d '\r' < "$HEADERS" | awk 'tolower($1) == "location:" { print $2 }')
}

curl -sS -i "$BASE/orders" -H 'Content-Type: application/json' -d "$BODY"
printf '\n'
place_order
curl -sS -i "$BASE$LOCATION" -H "Authorization: Bearer $BOB_TOKEN"
printf '\n'
```

The HTTP responses below are grouped by request, with the order ID shortened.

```text
HTTP/1.1 401 Unauthorized
{"statusCode":401,"code":"MISSING_USER_TOKEN","message":"the request must carry an Authorization Bearer token"}

{"id":"...","sku":"MUG-01","quantity":1,"status":"PENDING"}
HTTP/1.1 202 Accepted
Location: /orders/...

HTTP/1.1 404 Not Found
{"statusCode":404,"code":"ORDER_NOT_FOUND","message":"order ... does not exist"}
```

```text
invalid connect_error unauthorized
alice connected
bob connected
alice order.status {"orderId":"...","status":"RESERVED","occurredAt":"2026-12-03T14:00:58.436Z"}
alice order.status {"orderId":"...","status":"CONFIRMED","occurredAt":"2026-12-03T14:00:58.668Z"}
```

Both `order.status` lines carried the same ID as `Location`. Bob's listener stayed quiet.
To watch in a browser, open <http://127.0.0.1:13011>, paste the token issued for `alice` and click
Connect. Place another order with `place_order` to see both updates on the page.

Stop the gateway in terminal four with Ctrl+C while leaving the other services and the terminal
listener running. After `alice disconnected` and `bob disconnected` appear, place another order and
read its REST status until it settles.

```bash
place_order
for attempt in {1..50}; do
  RESULT=$(curl -fsS "$BASE$LOCATION" -H "Authorization: Bearer $ALICE_TOKEN")
  case "$RESULT" in
    *'"status":"CONFIRMED"'*) break ;;
  esac
  sleep 0.2
done
printf '%s\n' "$RESULT"
```

```text
{"id":"...","sku":"MUG-01","quantity":1,"status":"PENDING"}
HTTP/1.1 202 Accepted
Location: /orders/...
{"id":"...","sku":"MUG-01","quantity":1,"status":"CONFIRMED"}
```

Restart the gateway in terminal four.

```bash
npm run start:gateway:prod
```

The terminal listener reconnects automatically. Both users printed `connected` again and the
offline order produced zero `order.status` lines during the next second.

Before measuring, write down three predictions.

1. With the simulated payment delay set to zero, what median time will the client see from POST to
   `CONFIRMED`?
2. With 20 users placing orders and 20 sockets listening, how many events will reach the wrong room?
3. With 100 tabs for one user, how long will it take the slowest tab to receive the last update?

## 3. Run the measurement script

In terminal five, run `fg` to bring the listener to the foreground and stop it with Ctrl+C. Remove
the temporary header file and stop the four apps with Ctrl+C. Leave Compose running. The script
starts its own apps and uses their ports and queues.

```bash
rm -f "$HEADERS"
npm run measure:realtime
```

One run took **55.9 s** from command start to exit.

```text
{"run":"m7","amount":200,"wallMs":4310,"post":{"p50Ms":18,"p95Ms":37,"maxMs":129},"postToConfirmed":{"p50Ms":65,"p95Ms":122,"maxMs":234},"occurredToReceived":{"p50Ms":4,"p95Ms":9,"maxMs":23},"matchedFromEarly":0}
{"run":"m8","users":20,"ordersPerUser":10,"eventsPerUser":20,"stray":0}
{"run":"m9","sockets":100,"orderId":"...","lastArrivalMs":72}
{"run":"m10","amount":20,"settledWhileOff":20,"originalClientEvents":0,"freshClientEvents":0}
```

- `post` measures request start through reading the `202` response body. `postToConfirmed` runs
  from request start to the socket's `CONFIRMED` event. `occurredToReceived` starts at the
  envelope's `occurredAt`, which is set after the database commit. Both timestamps use the same
  machine clock. `wallMs` is the time spent in the M7 batch.
- The latency fields use nearest-rank percentiles. A `CONFIRMED` event that beats its own POST
  response waits in a buffer. `matchedFromEarly` counts the pairs matched by
  [`matchEarly`](https://github.com/chaugiakhang193/ShopFlow/blob/day06-done/scripts/measure-realtime.mjs#L158-L213).
- M8 watches `eventsPerUser` and `stray` across 20 user rooms. For every order the script checks
  `RESERVED` before `CONFIRMED` and verifies ownership. It submits each user's batch in turn.
- M9 reports `sockets` watching one `orderId`. `lastArrivalMs` measures POST start to the slowest
  socket's second event.
- M10 reports `amount` orders placed while the gateway is down, `settledWhileOff` orders that
  reached `CONFIRMED` before restart and the two clients' event counts. `originalClientEvents`
  counts the socket that was connected before shutdown. `freshClientEvents` counts a new socket
  during the first second after restart and handshake.

## 4. Read the numbers

Ranges are the minimum and maximum across five runs of `measure:realtime`.

| Metric                                                          | Range                       |
| --------------------------------------------------------------- | --------------------------- |
| M7 POST p50 / p95 / max                                         | 15–18 / 20–37 / 113–129 ms  |
| M7 POST to receipt of `CONFIRMED` p50 / p95 / max               | 51–65 / 66–122 / 206–234 ms |
| M7 `occurredAt` to receipt p50 / p95 / max                      | 4 / 5–9 / 8–23 ms           |
| M7 batch `wallMs` / `matchedFromEarly`                          | 3238–4310 ms / 0            |
| M8 events per user / stray                                      | 20 / 0                      |
| M9 last arrival across 100 sockets                              | 64–104 ms                   |
| M10 settled while off / old client events / fresh client events | 20 / 0 / 0                  |

The machine was an AMD Ryzen 5 7535HS (6 cores, 12 threads), with 15.2 GB RAM and Windows 11.
Node.js 24.18.0 ran on Windows. Postgres 18.6 and RabbitMQ 4.3.7 ran under Docker Desktop with
WSL2. The apps used `jose` 6.2.18, NestJS 12.2.0 and Socket.IO 4.8.4. The gateway's prefetch
was 10. Other applications were running.

**Measured.** All five M8 runs had zero stray events, and all 100 sockets in each M9 run received
both updates. In each M10 run all 20 orders settled while the gateway was down. The old socket
received zero events and a fresh socket stayed quiet during the one-second observation.

The same `day06-done` checkout ran `npm run measure:orders` and `npm run measure:workers` three times
each to repeat the Day 04 workload. Here is the comparison with the
[Day 04 runs](../day04/README.md#4-read-the-numbers).

| Metric                                        | Day 04                               | Day 06                                |
| --------------------------------------------- | ------------------------------------ | ------------------------------------- |
| M1 POST p50 / p95                             | 17.4–21.8 / 20.4–28.3 ms             | 22.9–44.6 / 34.2–89.5 ms              |
| M1 `lastResponseMs`                           | 271–338 ms                           | 374–699 ms                            |
| M2 `reserveMs`                                | 429–561 ms                           | 540–1007 ms                           |
| M3 drain after restart                        | 2612–3246 ms                         | 3749–5617 ms                          |
| M4 confirmed / out of stock / remaining stock | 20 / 10 / 0                          | 20 / 10 / 0                           |
| M5 confirmed / lost / duplicate charges       | 30 / 0 / 10                          | 30 / 0 / 10                           |
| M5 `reservedAtKill`                           | 10                                   | 10–19                                 |
| M6 drain at prefetch 1 / 10 / 50              | 15262–15783 / 1556–1614 / 466–662 ms | 15850–19483 / 1596–2173 / 750–1217 ms |

M6 times the drain of 200 parked deliveries from the payment worker's consuming log, with a
50 ms simulated charge. Prefetch 1 showed the largest absolute increase. The inventory worker
waits for one extra publisher confirm before each payment delivery, and the payment worker
also waits for its own status publish before acking. The ranges cover the whole drain across
separate runs of the two lessons.

**From the code and docs.**

- On both REST order routes the guard requires a Bearer token. Missing, invalid and expired
  credentials return `401`. The gateway rejects the same cases during the handshake.
  [REST guard](https://github.com/chaugiakhang193/ShopFlow/blob/day06-done/apps/order-service/src/orders/user-token.guard.ts#L27-L64)
  and [handshake tests](https://github.com/chaugiakhang193/ShopFlow/blob/day06-done/apps/notification-gateway/test/notification-gateway.e2e-spec.ts#L79-L102).
- `verifyUserToken` allows HS256, requires `exp`, checks issuer `shopflow` and requires `sub`
  to be a string matching `^[A-Za-z0-9_-]{1,64}$`. Without an expected subject, `jose` leaves the
  claim's type and shape to the app.
  [Verifier](https://github.com/chaugiakhang193/ShopFlow/blob/day06-done/libs/auth/src/verify-user-token.ts#L29-L51),
  [number, null and array cases](https://github.com/chaugiakhang193/ShopFlow/blob/day06-done/libs/auth/src/verify-user-token.spec.ts#L135-L150)
  and [claim validation in jose 6.2.18](https://github.com/panva/jose/blob/v6.2.18/src/lib/jwt_claims_set.ts).
- NestJS calls `afterInit` with the Socket.IO server. The gateway registers `server.use()` there and
  reads `socket.handshake.auth.token`. Calling `next(err)` sends `connect_error` to the client.
  [Gateway middleware](https://github.com/chaugiakhang193/ShopFlow/blob/day06-done/apps/notification-gateway/src/notification/order-status.gateway.ts#L37-L59),
  [NestJS 12.2.0 source](https://github.com/nestjs/nest/blob/v12.2.0/packages/websockets/web-sockets-controller.ts)
  and [Socket.IO v4 middleware](https://socket.io/docs/v4/middlewares/).
- The checked `sub` determines the socket's room. Every socket for that user joins `user:<id>`, and
  the gateway emits `order.status` to that room.
  [Join and emit](https://github.com/chaugiakhang193/ShopFlow/blob/day06-done/apps/notification-gateway/src/notification/order-status.gateway.ts#L61-L101)
  and [Socket.IO v4 rooms](https://socket.io/docs/v4/rooms/).
- The inventory worker commits, publishes `RESERVED` and waits for its confirm before it publishes
  `inventory.reserved`. That ordering puts a successfully published `RESERVED` ahead of
  `CONFIRMED` for the same order at a gateway that receives both. The gateway emits before any
  asynchronous I/O in its handler.
  [Inventory worker](https://github.com/chaugiakhang193/ShopFlow/blob/day06-done/apps/inventory-worker/src/inventory/order-created.consumer.ts#L90-L114)
  and [gateway consumer](https://github.com/chaugiakhang193/ShopFlow/blob/day06-done/apps/notification-gateway/src/notification/order-status.consumer.ts#L88-L96).
- Status delivery is best effort. A failed publish is logged and does not cause a nack for the
  incoming order event. The separate status confirm channel lets `inventory.reserved` go out
  even when that status channel closes.
  [Publish handling](https://github.com/chaugiakhang193/ShopFlow/blob/day06-done/apps/inventory-worker/src/inventory/order-created.consumer.ts#L126-L167)
  and [channel failure test](https://github.com/chaugiakhang193/ShopFlow/blob/day06-done/apps/inventory-worker/src/inventory/order-created.consumer.spec.ts#L48-L136).
- The gateway binds a server-named exclusive, auto-delete queue. RabbitMQ removes it when the
  gateway connection closes. RabbitMQ can confirm an unroutable publish, so the workers can
  finish while the gateway is off even when there is no status queue bound.
  [Queue declaration](https://github.com/chaugiakhang193/ShopFlow/blob/day06-done/apps/notification-gateway/src/notification/order-status.consumer.ts#L59-L69),
  [RabbitMQ 4.3 queues](https://github.com/rabbitmq/rabbitmq-website/blob/main/versioned_docs/version-4.3/queues.md)
  and [RabbitMQ 4.3 publisher confirms](https://github.com/rabbitmq/rabbitmq-website/blob/main/versioned_docs/version-4.3/confirms.md).
- `user_id` is nullable. Both workers skip publishing status events for legacy order rows with a
  `NULL` owner. The REST lookup also filters by owner.
  [Inventory worker](https://github.com/chaugiakhang193/ShopFlow/blob/day06-done/apps/inventory-worker/src/inventory/order-created.consumer.ts#L100-L106),
  [payment worker](https://github.com/chaugiakhang193/ShopFlow/blob/day06-done/apps/payment-worker/src/payment/inventory-reserved.consumer.ts#L104-L113)
  and [REST lookup](https://github.com/chaugiakhang193/ShopFlow/blob/day06-done/apps/order-service/src/orders/orders.repository.ts#L50-L62).

**Check your understanding.** Alice places three orders while the gateway is off. All three reach
`CONFIRMED` before it starts again. How many updates does her socket receive on reconnect? What
does an authenticated `GET` return for each order?

<details>
<summary>Answer</summary>

Zero updates from those orders. The old gateway queue disappeared when its connection closed.
The new gateway binds a new queue, which receives future messages. The database already has the
three committed statuses, so each `GET` returns `CONFIRMED`.

</details>

## 5. Known limits

- A status pushed while a socket is disconnected is lost to that socket. When the gateway is off,
  its queue disappears too. The demo page sets `reconnection: false`. A later lesson covers
  reconnecting and recovering missed updates.
- The gateway checks expiry at the handshake. An already connected socket stays open after `exp`.
- This lesson uses one gateway instance. A deployment with multiple instances needs a shared
  Socket.IO adapter to broadcast across servers.
- A failed status publish loses that update. When the inventory worker's status confirm channel
  closes, it stays closed until that worker restarts. Order processing continues through the
  separate `inventory.reserved` publish channel.
- The order service and both workers commit to Postgres before publishing to RabbitMQ. A process
  crash between those writes can leave the corresponding event missing. A later lesson covers the
  transactional outbox.
- The development token command and both authenticators share one HS256 secret. There is no
  login service.
- End-to-end tests and measurement scripts use the broker and database from `.env`. The
  inventory-worker and payment-worker suites purge `payment-worker.inventory-reserved`. The
  order-service and messaging-library suites purge `inventory-worker.order-created`. The two
  gateway suites do not call `purgeQueue`. Measurement scripts send real orders to those workers
  against their own benchmark SKUs. The order and worker measurements check queue depths and
  assume the queues have no unrelated messages.

## 6. Clean up

From the lesson worktree, stop the Compose project. This keeps its volumes for repeat runs.

```bash
docker compose -p shopflow-day06 down
```

To remove the worktree, return to the original checkout.

```bash
git worktree remove ../shopflow-day06
```
