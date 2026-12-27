// Shared helpers for the measurement scripts. Connection settings come
// from .env via node --env-file, and apps boot from dist/. BENCH- SKUs are
// tracked by the caller through createSkuTracker so a failed run cannot
// leave rows behind.
import assert from 'node:assert/strict';
import amqp from 'amqplib';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:net';
import { setTimeout as sleep } from 'node:timers/promises';
import { SignJWT } from 'jose';
import autocannon from 'autocannon';

export const ORDER_MAIN =
  'dist/apps/order-service/apps/order-service/src/main.js';
export const WORKER_MAIN =
  'dist/apps/inventory-worker/apps/inventory-worker/src/main.js';
export const PAYMENT_MAIN =
  'dist/apps/payment-worker/apps/payment-worker/src/main.js';
export const GATEWAY_MAIN =
  'dist/apps/notification-gateway/apps/notification-gateway/src/main.js';
export const ORDER_QUEUE_NAME = 'inventory-worker.order-created';
export const PAYMENT_QUEUE_NAME = 'payment-worker.inventory-reserved';
export const CONNECTIONS = 4;
export const POLL_MS = 10;
export const DRAIN_TIMEOUT_MS = 30000;
export const PAYMENT_READY_LINE =
  'payment-worker consuming inventory.reserved events';

export function dbOptions() {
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

export function rabbitUrl() {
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

// Runs one task on a short-lived connection.
async function withChannel(task) {
  const connection = await amqp.connect(rabbitUrl());
  let failure;
  let result;
  let closed = false;
  const rememberError = (error) => {
    failure ??= error;
  };
  // A failed passive declare emits a channel error as well as rejecting its RPC.
  connection.on('error', rememberError);
  connection.once('close', () => {
    closed = true;
  });
  try {
    const channel = await connection.createChannel();
    channel.on('error', rememberError);
    result = await task(channel);
  } catch (error) {
    rememberError(error);
  } finally {
    if (!closed) {
      try {
        await connection.close();
      } catch (error) {
        rememberError(error);
      }
    }
  }
  if (failure !== undefined) throw failure;
  return result;
}

// The broker's own count of parked messages and of consumers. checkQueue is
// a passive declare. It fails on a missing queue instead of creating one.
export function queueState(queueName) {
  return withChannel((channel) => channel.checkQueue(queueName));
}

export async function queueDepth(queueName) {
  const { messageCount } = await queueState(queueName);
  return messageCount;
}

// Fails while the order or payment queue has a message or a consumer. The
// workers of a measurement would process messages of another run along with
// the batches. A worker of another application would take some of the
// deliveries and settle them with its own delay and prefetch.
export async function expectIdleQueues() {
  for (const queueName of [ORDER_QUEUE_NAME, PAYMENT_QUEUE_NAME]) {
    const { messageCount, consumerCount } = await queueState(queueName);
    if (messageCount > 0 || consumerCount > 0) {
      throw new Error(
        `${queueName} has ${messageCount} messages and ${consumerCount} consumers. Let the workers finish the messages, then stop every other ShopFlow application.`,
      );
    }
  }
}

// Deletes the events of the given SKUs from a queue and returns every other
// message. When a connection closes, RabbitMQ 4.3 counts each unacked message
// as a failed delivery and drops it from a quorum queue after more than 20 of
// them. A nack with requeue does not count.
export async function removeEvents(queueName, skus) {
  if (skus.length === 0) return;
  await withChannel(async (channel) => {
    // The broker returns the unacked deliveries of a stopped worker when it
    // removes the consumer. A consumer of another application can stay.
    const deadline = Date.now() + 5000;
    while (
      (await channel.checkQueue(queueName)).consumerCount > 0 &&
      Date.now() < deadline
    ) {
      await sleep(50);
    }
    const others = [];
    for (;;) {
      const message = await channel.get(queueName);
      if (message === false) break;
      if (skus.some((sku) => message.content.includes(sku))) {
        channel.ack(message);
      } else {
        others.push(message);
      }
    }
    for (const message of others) channel.nack(message, false, true);
    // A synchronous broker call gives the nacks time to reach the queue before
    // the connection closes.
    if (others.length > 0) await channel.checkQueue(queueName);
  });
}

// Port 0 lets the OS pick a free loopback port. The probe socket closes
// before the app binds the same port.
export async function freePort() {
  const probe = createServer();
  probe.listen(0, '127.0.0.1');
  await once(probe, 'listening');
  const { port } = probe.address();
  await new Promise((resolve, reject) => {
    probe.close((error) => (error ? reject(error) : resolve()));
  });
  return port;
}

// waitForLine matches against the output source the caller passes.
// Callers pass the full log instead of the 4 KB tail. A busy worker can
// push the boot line out of the tail between two polls.
export async function waitForLine(child, getOutput, line) {
  // A cold machine can take far longer than a warm Nest boot. The
  // deadline only catches a boot that never finishes.
  const deadline = Date.now() + 30000;
  while (!getOutput().includes(line)) {
    if (child.spawnError) throw child.spawnError;
    if (
      child.exitCode !== null ||
      child.signalCode !== null ||
      Date.now() >= deadline
    ) {
      throw new Error('app failed to start:\n' + getOutput().slice(-4096));
    }
    await sleep(50);
  }
}

export async function stopApp(child) {
  if (
    child.pid === undefined ||
    child.exitCode !== null ||
    child.signalCode !== null
  )
    return;
  const exited = once(child, 'exit');
  child.kill();
  const timer = setTimeout(() => child.kill('SIGKILL'), 3000);
  try {
    await exited;
  } finally {
    clearTimeout(timer);
  }
}

// killHard sends SIGKILL straight away. On POSIX systems stopApp sends
// SIGTERM first and lets the app shut down. On Windows Node ends the
// process forcefully for both signals, and the two helpers behave the
// same. The unacked deliveries of a killed worker return to the queue.
export async function killHard(child) {
  if (child.exitCode !== null || child.signalCode !== null) return;
  const exited = once(child, 'exit');
  child.kill('SIGKILL');
  await exited;
}

// Boots one app process and captures its last 4 KB of output, enough to
// explain a failed boot, plus its full log for counting log lines. Reading
// both pipes also keeps the child from blocking on a full pipe buffer.
export function startApp(mainPath, env) {
  const child = spawn(process.execPath, [mainPath], {
    env: { ...process.env, ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
    windowsHide: true,
  });
  child.output = '';
  child.log = '';
  for (const stream of [child.stdout, child.stderr]) {
    stream.setEncoding('utf8');
    stream.on('data', (chunk) => {
      child.output = (child.output + chunk).slice(-4096);
      child.log += chunk;
    });
  }
  child.once('error', (error) => {
    child.spawnError = error;
  });
  return child;
}

async function waitForStart(child, line) {
  try {
    await waitForLine(child, () => child.log, line);
  } catch (error) {
    await stopApp(child);
    throw error;
  }
}

export async function startOrderService() {
  const port = await freePort();
  const origin = `http://127.0.0.1:${port}`;
  const child = startApp(ORDER_MAIN, {
    ORDER_SERVICE_PORT: String(port),
    LOG_LEVEL: 'info',
  });
  await waitForStart(child, `order-service listening on ${origin}`);
  return { child, ordersUrl: `${origin}/orders` };
}

// The subject pattern and the issuer mirror
// libs/auth/src/verify-user-token.ts and scripts/issue-token.mjs. A plain
// .mjs script cannot import the TypeScript source, so the files keep the
// values in step by review.
const TOKEN_ISSUER = 'shopflow';

// issueToken signs the JWT the order routes accept. The secret comes from
// .env through node --env-file, the same file the app reads it from.
export async function issueToken(userId) {
  const secret = process.env.JWT_SECRET;
  assert(
    secret !== undefined && Buffer.byteLength(secret, 'utf8') >= 32,
    'JWT_SECRET must be set to at least 32 bytes',
  );
  return new SignJWT({})
    .setProtectedHeader({ alg: 'HS256' })
    .setSubject(userId)
    .setIssuer(TOKEN_ISSUER)
    .setIssuedAt()
    .setExpirationTime('12h')
    .sign(new TextEncoder().encode(secret));
}

export async function startWorker() {
  const child = startApp(WORKER_MAIN, { LOG_LEVEL: 'info' });
  await waitForStart(child, 'inventory-worker consuming order.created events');
  return child;
}

// The payment worker joins the measured batches with delay 0 unless the
// caller overrides the PAYMENT_* knobs for its scenario.
export function startPaymentWorker(extraEnv = {}) {
  const child = startApp(PAYMENT_MAIN, {
    LOG_LEVEL: 'info',
    PAYMENT_DELAY_MS: '0',
    PAYMENT_FAIL: 'false',
    ...extraEnv,
  });
  return child;
}

export async function startGateway() {
  const port = await freePort();
  const url = `http://127.0.0.1:${port}`;
  const child = startApp(GATEWAY_MAIN, {
    NOTIFICATION_GATEWAY_PORT: String(port),
    LOG_LEVEL: 'info',
  });
  await waitForStart(child, `notification-gateway listening on ${url}`);
  return { child, url };
}

// createdSkus holds only SKUs this run inserted. Cleanup deletes every
// order and stock row for them.
export function createSkuTracker() {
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
  return { createdSkus, createSku, deleteCreatedSkus };
}

// Sends amount orders for sku and records the status code of each response.
// Latency samples come only from 202 responses. startedAt anchors
// lastResponseMs, the time from the batch start to the last response.
export function sendOrders(url, sku, amount, token, startedAt = Date.now()) {
  const statusCounts = {};
  const latencyMs = [];
  let lastResponseAt = startedAt;
  return new Promise((resolve, reject) => {
    const run = autocannon(
      {
        url,
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: `Bearer ${token}`,
        },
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

export async function readOrders(db, sku) {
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

export async function readStock(db, sku) {
  const { rows } = await db.query(
    'SELECT available FROM stock_items WHERE sku = $1',
    [sku],
  );
  return rows[0].available;
}

export function expectSame(label, actual, expected) {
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
export async function waitUntilDrained(db, sku, expectedTotal, signal) {
  const deadline = Date.now() + DRAIN_TIMEOUT_MS;
  for (;;) {
    signal?.throwIfAborted();
    const counts = await readOrders(db, sku);
    if (counts.total >= expectedTotal && counts.pending === 0) {
      return counts;
    }
    if (Date.now() > deadline) {
      throw new Error(
        `orders for ${sku} still PENDING after ${DRAIN_TIMEOUT_MS} ms: ${JSON.stringify(counts)}`,
      );
    }
    await sleep(POLL_MS, undefined, { signal });
  }
}

// Polls until no order of the batch is PENDING or RESERVED. At that point
// the payment worker has settled every reserved order too.
export async function waitUntilSettled(db, sku, expectedTotal) {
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
