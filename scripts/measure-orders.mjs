// Measures POST /orders latency of the built order-service at two simulated
// payment delays, then counts the stock taken by orders whose payment is
// declined. Each batch orders from its own BENCH- SKU in the database named by
// .env, and every BENCH- SKU created here is deleted before exit.
//
// Usage: npm run build && npm run measure:orders
// Output: one JSON line per measured batch.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:net';
import { setTimeout as sleep } from 'node:timers/promises';
import autocannon from 'autocannon';
import pg from 'pg';

const MAIN = 'dist/apps/order-service/apps/order-service/src/main.js';
const LOOPBACK = '127.0.0.1';
const CONNECTIONS = 4;
const AMOUNT = 60;
const WARMUP = 8;
const ROUNDS = 3;
const DELAYS_MS = [150, 500];
const DECLINED_AMOUNT = 8;
const DECLINED_DELAY_MS = 150;
// Extra stock keeps every request of a batch clear of a 409.
const STOCK_HEADROOM = 20;

const createdSkus = [];

function dbOptions() {
  const host = process.env.POSTGRES_HOST;
  assert(host === LOOPBACK || host === 'localhost', 'Postgres must be local');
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

// Port 0 lets the OS pick a free loopback port. The probe socket closes before
// the app binds the same port.
async function freePort() {
  const probe = createServer();
  probe.listen(0, LOOPBACK);
  await once(probe, 'listening');
  const { port } = probe.address();
  await new Promise((resolve, reject) => {
    probe.close((error) => (error ? reject(error) : resolve()));
  });
  return port;
}

async function waitForLine(child, getOutput, line) {
  const deadline = Date.now() + 8000;
  while (!getOutput().includes(line)) {
    if (child.spawnError) throw child.spawnError;
    if (child.exitCode !== null || Date.now() >= deadline) {
      throw new Error('order-service failed to start:\n' + getOutput());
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

// Boots one order-service process with the given payment settings, runs task
// against its /orders URL, then stops the process.
async function withApp(payment, task) {
  const port = await freePort();
  const origin = `http://${LOOPBACK}:${port}`;
  const child = spawn(process.execPath, [MAIN], {
    env: {
      ...process.env,
      ORDER_SERVICE_PORT: String(port),
      PAYMENT_DELAY_MS: String(payment.delayMs),
      PAYMENT_FAIL: String(payment.fail),
      LOG_LEVEL: 'info',
    },
    stdio: ['ignore', 'pipe', 'pipe'],
    windowsHide: true,
  });
  // The last 4 KB of app output is enough to explain a failed boot. Reading
  // both pipes also keeps the child from blocking on a full pipe buffer.
  let output = '';
  for (const stream of [child.stdout, child.stderr]) {
    stream.setEncoding('utf8');
    stream.on('data', (chunk) => {
      output = (output + chunk).slice(-4096);
    });
  }
  child.once('error', (error) => {
    child.spawnError = error;
  });

  try {
    await waitForLine(
      child,
      () => output,
      `order-service listening on ${origin}`,
    );
    return await task(`${origin}/orders`);
  } finally {
    await stopApp(child);
  }
}

async function createSku(db, available) {
  const suffix = randomUUID().replaceAll('-', '').slice(0, 24).toUpperCase();
  const sku = `BENCH-${suffix}`;
  await db.query('INSERT INTO stock_items (sku, available) VALUES ($1, $2)', [
    sku,
    available,
  ]);
  // createdSkus holds only SKUs this run inserted. Cleanup deletes every order
  // and stock row for them.
  createdSkus.push(sku);
  return sku;
}

// Sends amount orders for sku and records the status code of each response.
// Latency samples come only from 201 responses.
function sendOrders(url, sku, amount) {
  const statusCounts = {};
  const latencyMs = [];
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
            errors: result.errors,
            timeouts: result.timeouts,
          });
      },
    );
    run.on('response', (_client, statusCode, _bytes, responseTimeMs) => {
      statusCounts[statusCode] = (statusCounts[statusCode] ?? 0) + 1;
      if (statusCode === 201) latencyMs.push(responseTimeMs);
    });
  });
}

async function readOrders(db, sku) {
  const { rows } = await db.query(
    `SELECT count(*)::int AS total,
            count(*) FILTER (WHERE status = 'CONFIRMED')::int AS confirmed,
            count(*) FILTER (WHERE status = 'PAYMENT_FAILED')::int AS failed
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

// Nearest-rank percentile over samples sorted in ascending order.
function percentile(sorted, p) {
  return sorted[Math.ceil(sorted.length * p) - 1];
}

// A batch is reported only when every request returned 201, every order is
// CONFIRMED and the stock dropped by exactly amount.
async function confirmedBatch(db, url, amount) {
  const stockBefore = amount + STOCK_HEADROOM;
  const sku = await createSku(db, stockBefore);
  const result = await sendOrders(url, sku, amount);

  expectSame('HTTP status counts', result.statusCounts, { 201: amount });
  expectSame(
    'connection errors and timeouts',
    [result.errors, result.timeouts],
    [0, 0],
  );
  expectSame('orders', await readOrders(db, sku), {
    total: amount,
    confirmed: amount,
    failed: 0,
  });
  const stockAfter = await readStock(db, sku);
  expectSame('stock after', stockAfter, stockBefore - amount);

  const sorted = result.latencyMs.toSorted((a, b) => a - b);
  const p50Ms = percentile(sorted, 0.5);
  const p95Ms = percentile(sorted, 0.95);
  assert(p50Ms <= p95Ms, 'p50 must not exceed p95');
  return {
    amount,
    http: result.statusCounts,
    confirmed: amount,
    stockBefore,
    stockAfter,
    p50Ms,
    p95Ms,
  };
}

// A declined payment answers 502 and marks the order PAYMENT_FAILED. The stock
// deducted when the order was written stays deducted.
async function declinedBatch(db, url, amount) {
  const stockBefore = amount + STOCK_HEADROOM;
  const sku = await createSku(db, stockBefore);
  const result = await sendOrders(url, sku, amount);

  expectSame('HTTP status counts', result.statusCounts, { 502: amount });
  expectSame(
    'connection errors and timeouts',
    [result.errors, result.timeouts],
    [0, 0],
  );
  expectSame('orders', await readOrders(db, sku), {
    total: amount,
    confirmed: 0,
    failed: amount,
  });
  const stockAfter = await readStock(db, sku);
  expectSame('stock after', stockAfter, stockBefore - amount);

  return {
    amount,
    http: result.statusCounts,
    paymentFailed: amount,
    stockBefore,
    stockAfter,
  };
}

async function deleteCreatedSkus(db) {
  if (createdSkus.length === 0) return;
  // orders.sku is a foreign key to stock_items. Deleting orders first keeps
  // that key valid.
  await db.query('DELETE FROM orders WHERE sku = ANY($1)', [createdSkus]);
  await db.query('DELETE FROM stock_items WHERE sku = ANY($1)', [createdSkus]);
}

const db = new pg.Client(dbOptions());
await db.connect();
try {
  for (let round = 1; round <= ROUNDS; round++) {
    // Alternating the order of delays keeps warm-up effects from favouring one.
    const delays = round % 2 === 1 ? DELAYS_MS : DELAYS_MS.toReversed();
    for (const delayMs of delays) {
      const summary = await withApp({ delayMs, fail: false }, async (url) => {
        await confirmedBatch(db, url, WARMUP);
        return confirmedBatch(db, url, AMOUNT);
      });
      const line = { round, delayMs, connections: CONNECTIONS, ...summary };
      console.log(JSON.stringify(line));
    }
  }

  const declined = await withApp(
    { delayMs: DECLINED_DELAY_MS, fail: true },
    (url) => declinedBatch(db, url, DECLINED_AMOUNT),
  );
  const line = {
    run: 'declined',
    delayMs: DECLINED_DELAY_MS,
    connections: CONNECTIONS,
    ...declined,
  };
  console.log(JSON.stringify(line));
} finally {
  try {
    await deleteCreatedSkus(db);
  } finally {
    await db.end();
  }
}
