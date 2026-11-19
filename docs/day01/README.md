# Day 01 — From a health check to checkout

Run the same checkout request before and after commit `5.`. Compare the HTTP responses and verify what the
successful request wrote to Postgres.

| Checkpoint                                                                         | What runs                                           |
| ---------------------------------------------------------------------------------- | --------------------------------------------------- |
| [Start at `54777df`](https://github.com/chaugiakhang193/ShopFlow/tree/day01-start) | The health check works. There is no checkout route. |
| [Answer at `5f89a80`](https://github.com/chaugiakhang193/ShopFlow/tree/day01-done) | The next commit adds synchronous checkout.          |

## 1. Run the starting commit

Use Bash (Git Bash on Windows), Node.js 24.11 or later, Docker with Compose v2 support, and `curl`.
From the root of the ShopFlow clone, make a separate checkout for the lesson. It keeps this guide available
in the original checkout.

```bash
git worktree add --detach ../shopflow-day01 54777df6bd20d4bc9a34cbd784577a8cc34015a5
cd ../shopflow-day01
git log -1 --oneline
cp .env.example .env
export POSTGRES_PORT=15437 ORDER_SERVICE_PORT=13010 PAYMENT_FAIL=false
docker compose -p shopflow-day01 up -d --wait postgres
npm ci
npm run build
npm run start:prod
```

The lesson uses app port `13010`, Postgres port `15437`, and a separate Compose project and volume.

In a second terminal, run both requests. Before running the second one, predict its status code.

```bash
curl -i http://127.0.0.1:13010/health

curl -i -X POST http://127.0.0.1:13010/orders \
  -H "Content-Type: application/json" \
  -H "x-request-id: day01-order" \
  -d '{"sku":"MUG-01","quantity":2}'
```

`GET /health` returns `200` with `{"status":"ok","database":"up"}`. The order request returns `404`.

## 2. Run the answer commit

Stop the app with Ctrl+C in the first terminal. Stay in the lesson checkout and keep the Postgres container running.

```bash
git switch --detach 5f89a806c2e88a55edb956d149742b9e119717f2
git log -1 --oneline
npm ci
npm run build
npm run db:migrate
npm run start:prod
```

Repeat the same `POST /orders` request in the second terminal. It returns `201` with an order UUID,
`sku: "MUG-01"`, `quantity: 2`, and `status: "CONFIRMED"`. The response echoes `x-request-id: day01-order`.

From the lesson checkout, query Postgres in that second terminal.

```bash
docker compose -p shopflow-day01 exec -T postgres psql -U shopflow -d shopflow \
  -c "SELECT id, quantity, status FROM orders WHERE sku = 'MUG-01' ORDER BY created_at DESC LIMIT 1;" \
  -c "SELECT available FROM stock_items WHERE sku = 'MUG-01';"
```

The order ID should match the response and the stored status should be `CONFIRMED`. On a fresh lesson volume,
the migration starts with 10 units and the first request leaves 8. Each repeat deducts another 2 units.

## 3. Read the answer

The health check queries Postgres on both commits. The checkout route appears in the answer commit.

1. [OrdersController.create](https://github.com/chaugiakhang193/ShopFlow/blob/day01-done/apps/order-service/src/orders/orders.controller.ts#L21-L56) receives the order request.
2. [OrdersRepository.reserve](https://github.com/chaugiakhang193/ShopFlow/blob/day01-done/apps/order-service/src/orders/orders.repository.ts#L25-L52) writes a `PENDING` order and deducts stock in one transaction.
3. [OrdersService.checkout](https://github.com/chaugiakhang193/ShopFlow/blob/day01-done/apps/order-service/src/orders/orders.service.ts#L51-L93) charges the simulated payment, saves `CONFIRMED`, and simulates notification before returning the order.

**Check your understanding.** Which order status is written before payment starts?

<details>
<summary>Answer</summary>

`PENDING` is written in the stock reservation transaction. The service saves `CONFIRMED` after payment succeeds.

</details>

Stop the app with Ctrl+C. From the lesson checkout, stop the lesson's Postgres container.

```bash
docker compose -p shopflow-day01 down
```

The lesson volume is kept for repeat runs.
