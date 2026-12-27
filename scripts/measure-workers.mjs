// Measures the payment worker under failure and under load. M5 kills the
// payment worker while charges are in flight. Every unacked delivery
// returns to the queue, and the restarted worker charges some orders a
// second time. The script counts the charge start lines in both worker
// logs to report the duplicate charges and asserts that no order is lost.
// M6 parks 200 reserved orders in the payment queue and times how fast a
// payment worker with prefetch 1, 10 and 50 drains them at a fixed
// charge delay. Each batch orders from its own BENCH- SKU in the
// database named by .env. Every BENCH- SKU created here and its events in
// the two queues are deleted before exit, also after a failure.
//
// Stop every other ShopFlow application on the same broker first. The
// script refuses to start while either queue has a message or a consumer.
//
// Usage: npm run build && npm run measure:workers
// Output: one JSON line per measured batch.
import pg from 'pg';
import {
  CONNECTIONS,
  ORDER_QUEUE_NAME,
  PAYMENT_QUEUE_NAME,
  PAYMENT_READY_LINE,
  createSkuTracker,
  dbOptions,
  expectSame,
  issueToken,
  killHard,
  queueDepth,
  queueState,
  readOrders,
  readStock,
  removeEvents,
  sendOrders,
  startOrderService,
  startPaymentWorker,
  startWorker,
  stopApp,
  waitForLine,
  waitUntilSettled,
} from './measure-lib.mjs';
import { setTimeout as sleep } from 'node:timers/promises';

const M5_AMOUNT = 30;
const M5_DELAY_MS = '300';
const M5_PREFETCH = '10';
const M6_AMOUNT = 200;
const M6_DELAY_MS = '50';
const PREFETCH_LEVELS = [1, 10, 50];

// Polls until the kill window opens with at least one order settled and
// at least one still RESERVED. Each reserved order has a charge running or
// waits behind the prefetch ceiling.
async function waitUntilKillWindow(db, sku, expectedTotal) {
  const deadline = Date.now() + 30000;
  for (;;) {
    const counts = await readOrders(db, sku);
    if (
      counts.total >= expectedTotal &&
      counts.confirmed >= 1 &&
      counts.reserved >= 1
    ) {
      return counts;
    }
    if (Date.now() > deadline) {
      throw new Error(
        `no kill window for ${sku} after 30000 ms: ${JSON.stringify(counts)}`,
      );
    }
    await sleep(10);
  }
}

// Polls until every order of the batch sits in RESERVED and the payment
// queue holds an event for each of them. The inventory worker publishes
// after its transaction commits. The last events reach the queue later than
// the last status reaches the database.
async function waitUntilParked(db, sku, expectedTotal) {
  const deadline = Date.now() + 30000;
  for (;;) {
    const counts = await readOrders(db, sku);
    const reserved =
      counts.total >= expectedTotal &&
      counts.pending === 0 &&
      counts.reserved === expectedTotal;
    const depth = reserved ? await queueDepth(PAYMENT_QUEUE_NAME) : 0;
    if (reserved && depth >= expectedTotal) {
      return counts;
    }
    if (Date.now() > deadline) {
      throw new Error(
        `orders for ${sku} not parked after 30000 ms: ${JSON.stringify({ ...counts, paymentQueueDepth: depth })}`,
      );
    }
    await sleep(10);
  }
}

// A charge logs one start line per delivery attempt. Counting the start
// lines of both payment worker runs yields every charge that executed,
// including the ones a redelivery caused.
function countChargeStarts(log) {
  return log
    .split('\n')
    .filter((line) => line.includes('"op":"payment.charge","phase":"start"'))
    .length;
}

// M5 runs each charge for 300 ms while the worker holds up to 10
// deliveries. The kill lands with charges in flight, and the restarted
// worker charges again what the killed one left unacked.
async function killedBatch(db, tracker, url, amount, token, startPayment) {
  const sku = await tracker.createSku(db, amount);
  const first = startPayment();
  let reservedAtKill = 0;
  try {
    await waitForLine(first, () => first.log, PAYMENT_READY_LINE);
    const result = await sendOrders(url, sku, amount, token);
    expectSame('HTTP status counts', result.statusCounts, { 202: amount });
    expectSame(
      'connection errors and timeouts',
      [result.errors, result.timeouts],
      [0, 0],
    );
    const atKill = await waitUntilKillWindow(db, sku, amount);
    reservedAtKill = atKill.reserved;
    await killHard(first);
  } catch (error) {
    await stopApp(first);
    throw error;
  }

  const second = startPayment();
  try {
    await waitForLine(second, () => second.log, PAYMENT_READY_LINE);
    const counts = await waitUntilSettled(db, sku, amount);
    expectSame('orders after the restart', counts, {
      total: amount,
      pending: 0,
      reserved: 0,
      out_of_stock: 0,
      confirmed: amount,
      payment_failed: 0,
    });
    const depth = await queueDepth(PAYMENT_QUEUE_NAME);
    expectSame('payment queue depth after the restart', depth, 0);
    expectSame('stock after', await readStock(db, sku), 0);

    const chargeStarts =
      countChargeStarts(first.log) + countChargeStarts(second.log);
    return {
      amount,
      confirmed: counts.confirmed,
      lost: amount - counts.confirmed,
      reservedAtKill,
      chargeStarts,
      duplicateCharges: chargeStarts - amount,
      paymentQueueDepth: depth,
    };
  } finally {
    await stopApp(second);
  }
}

// M6 runs one round per prefetch level. The payment worker starts after
// the queue is full. drainMs starts when the worker logs its consuming
// line and leaves the Nest boot out of the number.
async function prefetchRound(db, tracker, url, amount, token, startPayment) {
  const sku = await tracker.createSku(db, amount);
  const result = await sendOrders(url, sku, amount, token);
  expectSame('HTTP status counts', result.statusCounts, { 202: amount });
  expectSame(
    'connection errors and timeouts',
    [result.errors, result.timeouts],
    [0, 0],
  );
  await waitUntilParked(db, sku, amount);
  const depth = await queueDepth(PAYMENT_QUEUE_NAME);
  expectSame(
    'payment queue depth while the payment worker is stopped',
    depth,
    amount,
  );

  const child = startPayment();
  try {
    await waitForLine(child, () => child.log, PAYMENT_READY_LINE);
    const drainStartedAt = Date.now();
    const counts = await waitUntilSettled(db, sku, amount);
    const drainMs = Date.now() - drainStartedAt;
    expectSame('orders after the drain', counts, {
      total: amount,
      pending: 0,
      reserved: 0,
      out_of_stock: 0,
      confirmed: amount,
      payment_failed: 0,
    });
    const finalDepth = await queueDepth(PAYMENT_QUEUE_NAME);
    expectSame('payment queue depth after the drain', finalDepth, 0);
    expectSame('stock after', await readStock(db, sku), 0);
    return {
      amount,
      confirmed: counts.confirmed,
      paymentQueueDepth: finalDepth,
      drainMs,
    };
  } finally {
    await stopApp(child);
  }
}

// Messages of another run would be charged and counted along with the
// batches. Another worker would take deliveries that are then not counted.
async function expectIdleQueues() {
  for (const queueName of [ORDER_QUEUE_NAME, PAYMENT_QUEUE_NAME]) {
    const { messageCount, consumerCount } = await queueState(queueName);
    if (messageCount > 0 || consumerCount > 0) {
      throw new Error(
        `${queueName} has ${messageCount} messages and ${consumerCount} consumers. Let the workers finish the messages, then stop every other ShopFlow application.`,
      );
    }
  }
}

const db = new pg.Client(dbOptions());
await db.connect();
const tracker = createSkuTracker();
let orderService;
let worker;
try {
  // The order service declares both queues when it starts.
  orderService = await startOrderService();
  await expectIdleQueues();
  worker = await startWorker();
  const token = await issueToken('bench');

  // M5: kill the payment worker mid-charge and settle everything again.
  const m5 = await killedBatch(
    db,
    tracker,
    orderService.ordersUrl,
    M5_AMOUNT,
    token,
    () =>
      startPaymentWorker({
        PAYMENT_DELAY_MS: M5_DELAY_MS,
        PAYMENT_PREFETCH: M5_PREFETCH,
      }),
  );
  console.log(JSON.stringify({ run: 'm5', connections: CONNECTIONS, ...m5 }));

  // M6: drain 200 parked events at prefetch 1, 10 and 50.
  for (const prefetch of PREFETCH_LEVELS) {
    const m6 = await prefetchRound(
      db,
      tracker,
      orderService.ordersUrl,
      M6_AMOUNT,
      token,
      () =>
        startPaymentWorker({
          PAYMENT_DELAY_MS: M6_DELAY_MS,
          PAYMENT_PREFETCH: String(prefetch),
        }),
    );
    console.log(
      JSON.stringify({ run: 'm6', connections: CONNECTIONS, prefetch, ...m6 }),
    );
  }
} catch (error) {
  // An error in the cleanup below would replace this one.
  console.error(error);
  process.exitCode = 1;
} finally {
  if (worker !== undefined) await stopApp(worker);
  if (orderService !== undefined) await stopApp(orderService.child);
  try {
    await removeEvents(ORDER_QUEUE_NAME, tracker.createdSkus);
    await removeEvents(PAYMENT_QUEUE_NAME, tracker.createdSkus);
  } finally {
    try {
      await tracker.deleteCreatedSkus(db);
    } finally {
      await db.end();
    }
  }
}
