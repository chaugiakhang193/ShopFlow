# Day 02 — Measuring the synchronous checkout

The checkout from Day 01 answers an order only after the simulated payment finishes. This lesson measures two
things on a local machine:

1. How p50 and p95 of `POST /orders` change when only the payment delay goes from 150 ms to 500 ms.
2. How many units of stock stay deducted when the payment declines.

| Checkpoint                                                                         | What runs                                                    |
| ---------------------------------------------------------------------------------- | ------------------------------------------------------------ |
| [Start at `fa19a66`](https://github.com/chaugiakhang193/ShopFlow/tree/day02-start) | Synchronous checkout works. There is no measurement script.  |
| [Answer at `44eb521`](https://github.com/chaugiakhang193/ShopFlow/tree/day02-done) | `npm run measure:orders` measures both delays and a decline. |

## 1. Time one order on the starting commit

Use Bash (Git Bash on Windows), Node.js 24.11 or later, Docker with Compose v2 support, and `curl`.
From the root of the ShopFlow clone, make a separate checkout for the lesson. It keeps this guide available
in the original checkout.

```bash
git worktree add --detach ../shopflow-day02 fa19a66c6633e59bebbcbcd5bae36311456700e1
cd ../shopflow-day02
git log -1 --oneline
cp .env.example .env
export POSTGRES_PORT=15437 ORDER_SERVICE_PORT=13010 PAYMENT_FAIL=false
docker compose -p shopflow-day02 up -d --wait postgres
npm ci
npm run build
npm run db:migrate
npm run start:prod
```

The lesson uses app port `13010`, Postgres port `15437`, and a separate Compose project and volume.
`.env.example` sets the simulated payment delay to 150 ms.

In a second terminal, send one order and print its status code and total time.

```bash
curl -s -o /dev/null -w '%{http_code} %{time_total}s\n' -X POST http://127.0.0.1:13010/orders \
  -H "Content-Type: application/json" \
  -H "x-request-id: day02-order" \
  -d '{"sku":"MUG-01","quantity":1}'
```

It prints `201` and the time in seconds. The first request after boot is slower. Send it two more times.

In the first terminal, find the log lines with `"reqId":"day02-order"` and `"phase":"end"`. Each line carries
the duration of one step in `ms`. On the machine described in section 3, one warm request logged these values:

| Step                | `ms`  |
| ------------------- | ----- |
| `orders.reserve`    | 14.1  |
| `payment.charge`    | 164.8 |
| `orders.setStatus`  | 5.1   |
| `notification.send` | 25.8  |
| `orders.create`     | 210.9 |

Before going on, write down three predictions:

- p50 and p95 of 60 orders sent over 4 connections with a 150 ms payment delay.
- The same two numbers with a 500 ms payment delay.
- How much stock is left after 8 declined orders on a SKU that starts with 28 units.

## 2. Run the answer commit

Stop the app with Ctrl+C in the first terminal. Stay in the lesson checkout and keep the Postgres container running.

```bash
git switch --detach 44eb52190f537059034b0166496c7bdcbbb647a0
git log -1 --oneline
npm ci
npm run build
npm run measure:orders
```

The script takes about 80 seconds. For each delay it boots the built app on a free loopback port, sends 8 warm-up
orders, then 60 measured orders. It repeats this 3 times and swaps the order of the two delays each round. A last
run boots the app with the payment set to decline and sends 8 orders.

Every batch orders from its own `BENCH-` SKU with 20 units of headroom. The script checks the HTTP status codes,
the stored orders, and the remaining stock before it prints a line. It deletes every `BENCH-` SKU it created
before it exits. The output has 7 JSON lines:

```text
{"round":1,"delayMs":150,"connections":4,"amount":60,"http":{"201":60},"confirmed":60,"stockBefore":80,"stockAfter":20,"p50Ms":203.1223,"p95Ms":230.3883}
{"round":1,"delayMs":500,"connections":4,"amount":60,"http":{"201":60},"confirmed":60,"stockBefore":80,"stockAfter":20,"p50Ms":565.9489,"p95Ms":579.3635}
...
{"run":"declined","delayMs":150,"connections":4,"amount":8,"http":{"502":8},"paymentFailed":8,"stockBefore":28,"stockAfter":20}
```

Compare the lines with your predictions.

## 3. Read the numbers

The ranges below come from 5 runs of the script, 15 batches of 60 orders per delay.

| Payment delay | p50 (ms)      | p95 (ms)      |
| ------------- | ------------- | ------------- |
| 150 ms        | 202.3 – 218.3 | 217.6 – 245.2 |
| 500 ms        | 559.4 – 574.1 | 577.0 – 588.5 |

Measured on an AMD Ryzen 5 7535HS (6 cores, 12 threads), Windows 11, Node.js 24.18.0 on Windows, Postgres 18.6
in Docker Desktop with WSL2, autocannon 8.0.0. Other applications were running. Absolute numbers differ between
machines. The gap between the two delays is the part to compare.

**Measured.** Take the median of the 15 batches for each delay. Adding 350 ms to the payment moved the median p50
from 206.3 ms to 571.2 ms (about 365 ms) and the median p95 from 231.1 ms to 579.1 ms (about 348 ms). In the 3 runs that included the decline, all 8 requests
returned `502`, all 8 orders were stored as `PAYMENT_FAILED`, and the stock went from 28 to 20.

**From the code, not measured separately.** The client waits for every step because
[OrdersService.checkout](https://github.com/chaugiakhang193/ShopFlow/blob/day02-done/apps/order-service/src/orders/orders.service.ts#L51-L93)
awaits them in sequence: reserve stock, charge the payment, save the status, send the notification. The stock is
deducted in the reserve transaction, which commits before the payment starts. The decline branch saves
`PAYMENT_FAILED` and returns, and no step gives the stock back.

The p50 values sit about 27–49 ms above the payment delay plus the 25 ms notification delay. This lesson does not
break that remainder down.

The script itself:

1. [sendOrders](https://github.com/chaugiakhang193/ShopFlow/blob/day02-done/scripts/measure-orders.mjs#L138-L171) counts the status code of every response and keeps the latency of `201` responses only.
2. [percentile](https://github.com/chaugiakhang193/ShopFlow/blob/day02-done/scripts/measure-orders.mjs#L202-L205) computes nearest-rank percentiles. The latency histogram of autocannon 8.0.0 has `p90` and `p97_5` but no `p95`.
3. [confirmedBatch](https://github.com/chaugiakhang193/ShopFlow/blob/day02-done/scripts/measure-orders.mjs#L207-L241) reports a batch only when all responses are `201`, all orders are `CONFIRMED`, and the stock dropped by exactly the batch size.
4. [declinedBatch](https://github.com/chaugiakhang193/ShopFlow/blob/day02-done/scripts/measure-orders.mjs#L243-L271) expects `502` for every request and checks that each declined order kept its deduction.

**Check your understanding.** A batch with a 500 ms payment delay reports a p50 of 571 ms. Which two simulated
steps account for 525 ms of it?

<details>
<summary>Answer</summary>

The payment waits 500 ms and the notification waits 25 ms. The rest covers the reserve transaction, the status
update, and the HTTP round trip, which this lesson does not measure one by one.

</details>

Stop the lesson's Postgres container from the lesson checkout.

```bash
docker compose -p shopflow-day02 down
```

The lesson volume is kept for repeat runs.
