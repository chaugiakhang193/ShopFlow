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
// orders from its own BENCH- SKU in the database named by .env, and every
// BENCH- SKU created here is deleted before exit.
//
// Usage: npm run build && npm run measure:orders
// Output: one JSON line per measured batch.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:net';
import { setTimeout as sleep } from 'node:timers/promises';
import amqp from 'amqplib';
import autocannon from 'autocannon';
import pg from 'pg';

const ORDER_MAIN = 'dist/apps/order-service/apps/order-service/src/main.js';
const WORKER_MAIN =
  'dist/apps/inventory-worker/apps/inventory-worker/src/main.js';
const PAYMENT_MAIN = 'dist/apps/payment-worker/apps/payment-worker/src/main.js';
const ORDER_QUEUE_NAME = 'inventory-worker.order-created';
const PAYMENT_QUEUE_NAME = 'payment-worker.inventory-reserved';
const CONNECTIONS = 4;
const POLL_MS = 10;
const DRAIN_TIMEOUT_MS = 30000;

const AMOUNT = 60;
const WARMUP = 8;
const ROUNDS = 3;
const M3_AMOUNT = 10;
const M4_AMOUNT = 30;
const M4_STOCK = 20;

// Connection settings come from .env via node --env-file. The broker and
// the database are only ever reached on loopback.
function dbOptions() {
  const host = process.env.POSTGRES_HOST;
  assert(
    host === '127.0.0.1' || host === 'localhost',
    'Postgres must be local',
  );
  const port = Number(process.env.POSTGRES_PORT);
  assert(Number.isInteger(port) && port > 0 && port <= 65535, 'Bad port');
  const { POSTGRES_USER, POSTGRES_PASSWORD, POSTGRES_DB } = process.env;
  assert(POSTGRES_USER && POSTGRES_PASSWORD && POSTGRES_DB, 'Missing DB env');
  return {
    host,
    port,
    user: POSTGRES_USER,
    password: POSTGRES_PASSWORD,
    database: POSTGRES_DB,
    connectionTimeoutMillis: 4000,
  };
}

function rabbitUrl() {
  const { RABBITMQ_USER, RABBITMQ_PASSWORD, RABBITMQ_PORT } = process.env;
  assert(RABBITMQ_USER && RABBITMQ_PASSWORD, 'Missing RabbitMQ env');
  const port = Number(RABBITMQ_PORT);
  assert(
    Number.isInteger(port) && port > 0 && port <= 65535,
    'Bad RABBITMQ_PORT',
  );
  const host = '127.0.0.1';
  return `amqp://${encodeURIComponent(RABBITMQ_USER)}:${encodeURIComponent(RABBITMQ_PASSWORD)}@${host}:${port}`;
}

// The broker's own count of parked messages, read through a short-lived
// connection that never consumes anything. checkQueue is a passive
// declare. It fails on a missing queue instead of creating one.
async function queueDepth(queueName) {
  const connection = await amqp.connect(rabbitUrl());
  try {
    const channel = await connection.createChannel();
    const reply = await channel.checkQueue(queueName);
    return reply.messageCount;
  } finally {
    await connection.close();
  }
}

// Port 0 lets the OS pick a free loopback port. The probe socket closes
// before the app binds the same port.
async function freePort() {
  const probe = createServer();
  probe.listen(0, '127.0.0.1');
  await once(probe, 'listening');
  const { port } = probe.address();
  await new Promise((resolve, reject) => {
    probe.close((error) => (error ? reject(error) : resolve()));
  });
  return port;
}

async function waitForLine(child, line) {
  const deadline = Date.now() + 15000;
  while (!child.output.includes(line)) {
    if (child.spawnError) throw child.spawnError;
    if (child.exitCode !== null || Date.now() >= deadline) {
      throw new Error('app failed to start:\n' + child.output);
    }
    await sleep(50);
  }
}

async function stopApp(child) {
  if (child.exitCode !== null || child.signalCode !== null) return;
  const exited = once(child, 'exit');
  child.kill();
  const timer = setTimeout(() => child.kill('SIGKILL'), 3000);
  try {
    await exited;
  } finally {
    clearTimeout(timer);
  }
}

// Boots one app process and keeps the last 4 KB of its output. Reading
// both pipes also keeps the child from blocking on a full pipe buffer.
function startApp(mainPath, env) {
  const child = spawn(process.execPath, [mainPath], {
    env: { ...process.env, ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
    windowsHide: true,
  });
  child.output = '';
  for (const stream of [child.stdout, child.stderr]) {
    stream.setEncoding('utf8');
    stream.on('data', (chunk) => {
      child.output = (child.output + chunk).slice(-4096);
    });
  }
  child.once('error', (error) => {
    child.spawnError = error;
  });
  return child;
}

async function startOrderService() {
  const port = await freePort();
  const origin = `http://127.0.0.1:${port}`;
  const child = startApp(ORDER_MAIN, {
    ORDER_SERVICE_PORT: String(port),
    LOG_LEVEL: 'info',
  });
  await waitForLine(child, `order-service listening on ${origin}`);
  return { child, ordersUrl: `${origin}/orders` };
}

async function startWorker() {
  const child = startApp(WORKER_MAIN, { LOG_LEVEL: 'info' });
  await waitForLine(child, 'inventory-worker consuming order.created events');
  return child;
}

// The payment worker joins the measured batches with delay 0 unless the
// caller overrides the PAYMENT_* knobs for its scenario.
function startPaymentWorker(extraEnv = {}) {
  return startApp(PAYMENT_MAIN, {
    LOG_LEVEL: 'info',
    PAYMENT_DELAY_MS: '0',
    PAYMENT_FAIL: 'false',
    ...extraEnv,
  });
}

// createdSkus holds only SKUs this run inserted. Cleanup deletes every
// order and stock row for them.
function createSkuTracker() {
  const createdSkus = [];
  const createSku = async (db, available) => {
    const suffix = randomUUID().replaceAll('-', '').slice(0, 24).toUpperCase();
    const sku = `BENCH-${suffix}`;
    await db.query('INSERT INTO stock_items (sku, available) VALUES ($1, $2)', [
      sku,
      available,
    ]);
    createdSkus.push(sku);
    return sku;
  };
  const deleteCreatedSkus = async (db) => {
    if (createdSkus.length === 0) return;
    // orders.sku is a foreign key to stock_items. Deleting orders first
    // keeps that key valid.
    await db.query('DELETE FROM orders WHERE sku = ANY($1)', [createdSkus]);
    await db.query('DELETE FROM stock_items WHERE sku = ANY($1)', [
      createdSkus,
    ]);
  };
  return { createSku, deleteCreatedSkus };
}

// Sends amount orders for sku and records the status code of each response.
// Latency samples come only from 202 responses. startedAt anchors
// lastResponseMs, the time from the batch start to the last response.
function sendOrders(url, sku, amount, startedAt = Date.now()) {
  const statusCounts = {};
  const latencyMs = [];
  let lastResponseAt = startedAt;
  return new Promise((resolve, reject) => {
    const run = autocannon(
      {
        url,
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ sku, quantity: 1 }),
        connections: CONNECTIONS,
        pipelining: 1,
        amount,
        timeout: 5,
      },
      (error, result) => {
        if (error) reject(error);
        else
          resolve({
            statusCounts,
            latencyMs,
            lastResponseMs: lastResponseAt - startedAt,
            errors: result.errors,
            timeouts: result.timeouts,
          });
      },
    );
    run.on('response', (_client, statusCode, _bytes, responseTimeMs) => {
      statusCounts[statusCode] = (statusCounts[statusCode] ?? 0) + 1;
      if (statusCode === 202) latencyMs.push(responseTimeMs);
      lastResponseAt = Date.now();
    });
  });
}

async function readOrders(db, sku) {
  const { rows } = await db.query(
    `SELECT count(*)::int AS total,
            count(*) FILTER (WHERE status = 'PENDING')::int AS pending,
            count(*) FILTER (WHERE status = 'RESERVED')::int AS reserved,
            count(*) FILTER (WHERE status = 'OUT_OF_STOCK')::int AS out_of_stock,
            count(*) FILTER (WHERE status = 'CONFIRMED')::int AS confirmed,
            count(*) FILTER (WHERE status = 'PAYMENT_FAILED')::int AS payment_failed
       FROM orders WHERE sku = $1`,
    [sku],
  );
  return rows[0];
}

async function readStock(db, sku) {
  const { rows } = await db.query(
    'SELECT available FROM stock_items WHERE sku = $1',
    [sku],
  );
  return rows[0].available;
}

function expectSame(label, actual, expected) {
  try {
    assert.deepStrictEqual(actual, expected);
  } catch {
    throw new Error(
      `${label}: expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`,
    );
  }
}

// Polls the order counts of one batch every POLL_MS until at least
// expectedTotal orders exist and none is PENDING anymore, or throws when
// the drain exceeds DRAIN_TIMEOUT_MS. The total guard keeps an early poll
// from mistaking a not-yet-inserted batch for a finished one.
async function waitUntilDrained(db, sku, expectedTotal) {
  const deadline = Date.now() + DRAIN_TIMEOUT_MS;
  for (;;) {
    const counts = await readOrders(db, sku);
    if (counts.total >= expectedTotal && counts.pending === 0) {
      return counts;
    }
    if (Date.now() > deadline) {
      throw new Error(
        `orders for ${sku} still PENDING after ${DRAIN_TIMEOUT_MS} ms: ${JSON.stringify(counts)}`,
      );
    }
    await sleep(POLL_MS);
  }
}

// Polls until no order of the batch is PENDING or RESERVED. At that point
// the payment worker has settled every reserved order too.
async function waitUntilSettled(db, sku, expectedTotal) {
  const deadline = Date.now() + DRAIN_TIMEOUT_MS;
  for (;;) {
    const counts = await readOrders(db, sku);
    if (
      counts.total >= expectedTotal &&
      counts.pending === 0 &&
      counts.reserved === 0
    ) {
      return counts;
    }
    if (Date.now() > deadline) {
      throw new Error(
        `orders for ${sku} not settled after ${DRAIN_TIMEOUT_MS} ms: ${JSON.stringify(counts)}`,
      );
    }
    await sleep(POLL_MS);
  }
}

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
async function reserveBatch(db, tracker, url, amount) {
  const warmupSku = await tracker.createSku(db, WARMUP);
  await sendOrders(url, warmupSku, WARMUP);
  await waitUntilSettled(db, warmupSku, WARMUP);

  const sku = await tracker.createSku(db, amount);
  const startedAt = Date.now();
  // The autocannon end callback fires on the library's sampling tick, up to
  // one second after the last response. reserveMs is stamped when the drain
  // poll resolves, before the batch waits on that callback.
  const drained = waitUntilDrained(db, sku, amount).then(() => ({
    reserveMs: Date.now() - startedAt,
  }));
  const result = await sendOrders(url, sku, amount, startedAt);
  const { reserveMs } = await drained;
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
async function stoppedBatch(db, tracker, url, amount) {
  const sku = await tracker.createSku(db, amount);
  const result = await sendOrders(url, sku, amount);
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
async function contestedBatch(db, tracker, url, amount, stock) {
  const sku = await tracker.createSku(db, stock);
  const result = await sendOrders(url, sku, amount);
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
  orderService = await startOrderService();
  worker = await startWorker();
  paymentWorker = startPaymentWorker();

  for (let round = 1; round <= ROUNDS; round++) {
    const summary = await reserveBatch(
      db,
      tracker,
      orderService.ordersUrl,
      AMOUNT,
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
  );
  console.log(
    JSON.stringify({ run: 'm4', connections: CONNECTIONS, ...contested }),
  );
} finally {
  if (paymentWorker !== undefined) await stopApp(paymentWorker);
  if (worker !== undefined) await stopApp(worker);
  if (orderService !== undefined) await stopApp(orderService.child);
  try {
    await tracker.deleteCreatedSkus(db);
  } finally {
    await db.end();
  }
}
