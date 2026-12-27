// Measures the event-driven checkout. POST /orders answers 202 as soon as
// the order row is stored and the OrderCreated event is confirmed by
// RabbitMQ. The inventory-worker moves each order out of PENDING
// afterwards, and the payment-worker settles every reserved order. M1 is
// the latency of the 202 answers. M2 is the time from just before the
// first request until the drain poll first sees every order out of
// PENDING. lastResponseMs is the time to the last response. The gap
// between it and M2 is the workers' catch-up. M3 stops the inventory
// worker, parks the events in the queue, and drains it again after
// restart. M4 races 30 orders for 20 units and expects the overflow to
// end OUT_OF_STOCK without overselling. The payment worker runs with
// delay 0 and settles every reserved order as CONFIRMED. Each batch
// orders from its own BENCH- SKU in the database named by .env. Every
// BENCH- SKU created here and its events in the two queues are deleted
// before exit, also after a failure.
//
// Stop every other ShopFlow application on the same broker first. The
// script refuses to start while either queue has a message or a consumer.
//
// Usage: npm run build && npm run measure:orders
// Output: one JSON line per measured batch.
import assert from 'node:assert/strict';
import pg from 'pg';
import {
  CONNECTIONS,
  ORDER_QUEUE_NAME,
  PAYMENT_QUEUE_NAME,
  createSkuTracker,
  dbOptions,
  expectIdleQueues,
  expectSame,
  issueToken,
  queueDepth,
  readOrders,
  readStock,
  removeEvents,
  sendOrders,
  startOrderService,
  startPaymentWorker,
  startWorker,
  stopApp,
  waitUntilDrained,
  waitUntilSettled,
} from './measure-lib.mjs';

const AMOUNT = 60;
const WARMUP = 8;
const ROUNDS = 3;
const M3_AMOUNT = 10;
const M4_AMOUNT = 30;
const M4_STOCK = 20;

// Nearest-rank percentile over samples sorted in ascending order.
function percentile(sorted, p) {
  return sorted[Math.ceil(sorted.length * p) - 1];
}

// An M1+M2 batch runs a warm-up first, then the measured batch. M1 is
// the nearest-rank p50 and p95 over the 202 responses. M2 is the wall
// time from just before the first request until the drain poll first
// sees every order out of PENDING. lastResponseMs marks the last 202.
// The workers can settle the last order before its 202 reaches the
// client, and M2 may come out below lastResponseMs. The settled counts
// are read once the payment worker has finished too.
async function reserveBatch(db, tracker, url, amount, token) {
  const warmupSku = await tracker.createSku(db, WARMUP);
  await sendOrders(url, warmupSku, WARMUP, token);
  await waitUntilSettled(db, warmupSku, WARMUP);

  const sku = await tracker.createSku(db, amount);
  const startedAt = Date.now();
  // The autocannon end callback fires on the library's sampling tick, up to
  // one second after the last response. reserveMs is stamped when the drain
  // poll resolves, before the batch waits on that callback.
  const controller = new AbortController();
  const drained = waitUntilDrained(db, sku, amount, controller.signal).then(
    () => ({
      reserveMs: Date.now() - startedAt,
    }),
  );
  const sent = sendOrders(url, sku, amount, token, startedAt);
  const [result, { reserveMs }] = await Promise.all([sent, drained]).catch(
    async (error) => {
      controller.abort();
      await Promise.allSettled([sent, drained]);
      throw error;
    },
  );
  const settled = await waitUntilSettled(db, sku, amount);

  expectSame('HTTP status counts', result.statusCounts, { 202: amount });
  expectSame(
    'connection errors and timeouts',
    [result.errors, result.timeouts],
    [0, 0],
  );
  expectSame('orders settled', settled, {
    total: amount,
    pending: 0,
    reserved: 0,
    out_of_stock: 0,
    confirmed: amount,
    payment_failed: 0,
  });
  expectSame('stock after', await readStock(db, sku), 0);

  const sorted = result.latencyMs.toSorted((a, b) => a - b);
  const p50Ms = percentile(sorted, 0.5);
  const p95Ms = percentile(sorted, 0.95);
  assert(p50Ms <= p95Ms, 'p50 must not exceed p95');
  return {
    amount,
    http: result.statusCounts,
    confirmed: settled.confirmed,
    paymentFailed: settled.payment_failed,
    p50Ms,
    p95Ms,
    lastResponseMs: result.lastResponseMs,
    reserveMs,
  };
}

// The first half of an M3 batch runs with the inventory worker stopped.
// Every order stays PENDING and its event stays parked in the order
// queue. The payment queue stays empty because no reservation can commit
// while the inventory worker is down.
async function stoppedBatch(db, tracker, url, amount, token) {
  const sku = await tracker.createSku(db, amount);
  const result = await sendOrders(url, sku, amount, token);
  expectSame('HTTP status counts', result.statusCounts, { 202: amount });
  expectSame(
    'connection errors and timeouts',
    [result.errors, result.timeouts],
    [0, 0],
  );
  const parked = await readOrders(db, sku);
  expectSame('orders while the worker is stopped', parked, {
    total: amount,
    pending: amount,
    reserved: 0,
    out_of_stock: 0,
    confirmed: 0,
    payment_failed: 0,
  });
  const depth = await queueDepth(ORDER_QUEUE_NAME);
  expectSame('order queue depth while the worker is stopped', depth, amount);
  const paymentDepth = await queueDepth(PAYMENT_QUEUE_NAME);
  expectSame(
    'payment queue depth while the worker is stopped',
    paymentDepth,
    0,
  );
  return {
    amount,
    http: result.statusCounts,
    pending: parked.pending,
    orderQueueDepth: depth,
    paymentQueueDepth: paymentDepth,
    sku,
  };
}

// The second half of an M3 batch runs with the worker back. It drains
// the parked events until both queues are empty again. drainMs includes
// the worker boot and the payment settlement of the batch.
async function resumedBatch(db, sku, amount, workerStartedAt) {
  const counts = await waitUntilSettled(db, sku, amount);
  expectSame('orders after the workers drained the queue', counts, {
    total: amount,
    pending: 0,
    reserved: 0,
    out_of_stock: 0,
    confirmed: amount,
    payment_failed: 0,
  });
  const depth = await queueDepth(ORDER_QUEUE_NAME);
  expectSame('order queue depth after the drain', depth, 0);
  const paymentDepth = await queueDepth(PAYMENT_QUEUE_NAME);
  expectSame('payment queue depth after the drain', paymentDepth, 0);
  return {
    amount,
    confirmed: counts.confirmed,
    paymentFailed: counts.payment_failed,
    orderQueueDepth: depth,
    paymentQueueDepth: paymentDepth,
    drainMs: Date.now() - workerStartedAt,
  };
}

// An M4 batch sends more orders than units. The worker must refuse the
// overflow as OUT_OF_STOCK without overselling, and the payment worker
// settles only the orders that took stock.
async function contestedBatch(db, tracker, url, amount, stock, token) {
  const sku = await tracker.createSku(db, stock);
  const result = await sendOrders(url, sku, amount, token);
  expectSame('HTTP status counts', result.statusCounts, { 202: amount });
  expectSame(
    'connection errors and timeouts',
    [result.errors, result.timeouts],
    [0, 0],
  );
  const counts = await waitUntilSettled(db, sku, amount);
  expectSame('orders settled', counts, {
    total: amount,
    pending: 0,
    reserved: 0,
    out_of_stock: amount - stock,
    confirmed: stock,
    payment_failed: 0,
  });
  expectSame('stock after', await readStock(db, sku), 0);
  const paymentDepth = await queueDepth(PAYMENT_QUEUE_NAME);
  expectSame('payment queue depth after the batch', paymentDepth, 0);
  return {
    amount,
    http: result.statusCounts,
    settled: stock,
    outOfStock: amount - stock,
    stockAfter: 0,
  };
}

const db = new pg.Client(dbOptions());
await db.connect();
const tracker = createSkuTracker();
let orderService;
let worker;
let paymentWorker;
try {
  // The order service declares both queues when it starts.
  orderService = await startOrderService();
  await expectIdleQueues();
  worker = await startWorker();
  paymentWorker = await startPaymentWorker();
  const token = await issueToken('bench');

  for (let round = 1; round <= ROUNDS; round++) {
    const summary = await reserveBatch(
      db,
      tracker,
      orderService.ordersUrl,
      AMOUNT,
      token,
    );
    console.log(
      JSON.stringify({ round, connections: CONNECTIONS, ...summary }),
    );
  }

  // M3: park events with the worker stopped, then drain them on restart.
  await stopApp(worker);
  worker = undefined;
  const stopped = await stoppedBatch(
    db,
    tracker,
    orderService.ordersUrl,
    M3_AMOUNT,
    token,
  );
  console.log(
    JSON.stringify({ run: 'm3-stopped', connections: CONNECTIONS, ...stopped }),
  );
  const resumedAt = Date.now();
  worker = await startWorker();
  const resumed = await resumedBatch(db, stopped.sku, M3_AMOUNT, resumedAt);
  console.log(
    JSON.stringify({ run: 'm3-resumed', connections: CONNECTIONS, ...resumed }),
  );

  // M4: more orders than units on the SKU.
  const contested = await contestedBatch(
    db,
    tracker,
    orderService.ordersUrl,
    M4_AMOUNT,
    M4_STOCK,
    token,
  );
  console.log(
    JSON.stringify({ run: 'm4', connections: CONNECTIONS, ...contested }),
  );
} catch (error) {
  // An error in the cleanup below would replace this one.
  console.error(error);
  process.exitCode = 1;
} finally {
  if (paymentWorker !== undefined) await stopApp(paymentWorker);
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
