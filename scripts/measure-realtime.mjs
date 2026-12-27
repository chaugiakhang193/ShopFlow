// Measures the realtime path from the browser's point of view. A client
// socket joins one user room, orders go in over REST, and the script
// times what the socket delivers. M7 is the latency of 200 confirmed
// orders: the wall time from the POST to the CONFIRMED event, and from
// the event's occurredAt to the moment the client received it, both on
// one machine clock. M8 checks isolation across 20 users: every client
// sees exactly its own 20 events, in order, none of anybody else's. M9
// fans one order out to 100 sockets of the same user and times how late
// the slowest socket is. M10 stops the gateway, settles 20 orders, and
// shows that a fresh client of the restarted gateway receives nothing:
// the exclusive queue died with the old connection. Every batch orders
// from its own BENCH- SKU. Every BENCH- SKU created here and its events in
// the order and payment queues are deleted before exit, also after a
// failure.
//
// Stop every other ShopFlow application on the same broker first. The
// script refuses to start while one of these queues has a message or a
// consumer.
//
// Usage: npm run build && npm run measure:realtime
// Output: one JSON line per measured scenario; exit 1 on any missing or
// stray event.
import assert from 'node:assert/strict';
import { setTimeout as sleep } from 'node:timers/promises';
import pg from 'pg';
import { io } from 'socket.io-client';
import {
  ORDER_QUEUE_NAME,
  PAYMENT_QUEUE_NAME,
  createSkuTracker,
  dbOptions,
  expectIdleQueues,
  expectSame,
  issueToken,
  removeEvents,
  sendOrders,
  startGateway,
  startOrderService,
  startPaymentWorker,
  startWorker,
  stopApp,
  waitUntilSettled,
} from './measure-lib.mjs';

const M7_AMOUNT = 200;
const M8_USERS = 20;
const M8_ORDERS_PER_USER = 10;
const M9_SOCKETS = 100;
const M10_AMOUNT = 20;
// A reconnect storm or a slow settle must not hang the run. The deadline
// only catches a delivery that never comes.
const EVENT_TIMEOUT_MS = 30000;
// M10 asserts the absence of events. A client that stays quiet through
// this idle window after the settled marker is counted as receiving none.
const M10_IDLE_MS = 1000;

function percentile(sorted, p) {
  return sorted[Math.ceil(sorted.length * p) - 1];
}

function summarize(samples) {
  const sorted = samples.toSorted((a, b) => a - b);
  return {
    p50Ms: percentile(sorted, 0.5),
    p95Ms: percentile(sorted, 0.95),
    maxMs: sorted[sorted.length - 1],
  };
}

// waitFor polls a condition until it holds or the deadline passes. The
// settled statuses in the database are the markers; nothing sleeps on a
// fixed delay while waiting for events.
async function waitFor(condition, deadlineMs = EVENT_TIMEOUT_MS) {
  const deadline = Date.now() + deadlineMs;
  for (;;) {
    if (condition()) return;
    if (Date.now() > deadline) {
      throw new Error('condition not met before the deadline');
    }
    await sleep(10);
  }
}

// connectSocket resolves once the gateway accepted the handshake, and
// collects every order.status payload of that socket.
async function connectSocket(url, token) {
  const socket = io(url, { auth: { token }, reconnection: false });
  const received = [];
  socket.on('order.status', (payload) =>
    received.push({ at: Date.now(), ...payload }),
  );
  await new Promise((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new Error('gateway handshake timed out')),
      EVENT_TIMEOUT_MS,
    );
    socket.once('connect', () => {
      clearTimeout(timer);
      resolve();
    });
    socket.once('connect_error', (error) => {
      clearTimeout(timer);
      reject(new Error(`gateway handshake rejected: ${error.message}`));
    });
  });
  return { socket, received };
}

// waitClosed resolves when the socket is gone for good, so a restart in
// M10 never races the old connection's queue teardown.
async function waitClosed(socket) {
  if (!socket.connected) return;
  await new Promise((resolve) => {
    const timer = setTimeout(resolve, 5000);
    socket.once('disconnect', () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

const postJson = (ordersUrl, token, body) =>
  fetch(ordersUrl, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      authorization: `Bearer ${token}`,
    },
    body: JSON.stringify(body),
  });

const db = new pg.Client(dbOptions());
await db.connect();
const tracker = createSkuTracker();
let orderService;
let worker;
let paymentWorker;
let gateway;
const sockets = [];
try {
  // The order service declares both queues when it starts.
  orderService = await startOrderService();
  await expectIdleQueues();
  worker = await startWorker();
  paymentWorker = await startPaymentWorker();
  gateway = await startGateway();
  const ordersUrl = orderService.ordersUrl;

  // M7: one client, 200 orders, sequential posts. The pending map is
  // filled after each 202. A CONFIRMED that beats its own POST response
  // waits in the early buffer. The wait after the posts pairs every early
  // event whose order is in the pending map, until the map is empty. An
  // early event left over at that point is a stray one.
  {
    const sku = await tracker.createSku(db, M7_AMOUNT);
    const token = await issueToken('bench');
    const { socket } = await connectSocket(gateway.url, token);
    sockets.push(socket);

    const pending = new Map();
    const early = [];
    const postMs = [];
    const postToConfirmedMs = [];
    const occurredToReceivedMs = [];
    const record = (postAt, receivedAt, occurredAt) => {
      postToConfirmedMs.push(receivedAt - postAt);
      occurredToReceivedMs.push(receivedAt - Date.parse(occurredAt));
    };
    socket.on('order.status', (payload) => {
      if (payload.status !== 'CONFIRMED') return;
      const postAt = pending.get(payload.orderId);
      const receivedAt = Date.now();
      if (postAt === undefined) {
        early.push({ receivedAt, ...payload });
        return;
      }
      pending.delete(payload.orderId);
      record(postAt, receivedAt, payload.occurredAt);
    });

    // matchEarly pairs the early events whose POST response has arrived
    // and removes them from the buffer. It returns the number of pairs.
    const matchEarly = () => {
      let matched = 0;
      for (let i = early.length - 1; i >= 0; i--) {
        const event = early[i];
        const postAt = pending.get(event.orderId);
        if (postAt === undefined) continue;
        pending.delete(event.orderId);
        record(postAt, event.receivedAt, event.occurredAt);
        early.splice(i, 1);
        matched += 1;
      }
      return matched;
    };

    const startedAt = Date.now();
    for (let i = 0; i < M7_AMOUNT; i++) {
      const postAt = Date.now();
      const res = await postJson(ordersUrl, token, { sku, quantity: 1 });
      const body = await res.json();
      expectSame('M7 HTTP status', res.status, 202);
      pending.set(body.id, postAt);
      postMs.push(Date.now() - postAt);
    }
    const settled = await waitUntilSettled(db, sku, M7_AMOUNT);
    let matchedFromEarly = 0;
    await waitFor(() => {
      matchedFromEarly += matchEarly();
      return pending.size === 0;
    });
    expectSame('M7 orders settled', settled.confirmed, M7_AMOUNT);
    expectSame('M7 missing CONFIRMED events', pending.size, 0);
    expectSame('M7 stray CONFIRMED events', early.length, 0);
    console.log(
      JSON.stringify({
        run: 'm7',
        amount: M7_AMOUNT,
        wallMs: Date.now() - startedAt,
        post: summarize(postMs),
        postToConfirmed: summarize(postToConfirmedMs),
        occurredToReceived: summarize(occurredToReceivedMs),
        matchedFromEarly,
      }),
    );
    socket.close();
    await waitClosed(socket);
  }

  // M8: 20 users, 10 orders each, one socket and one SKU per user. A
  // user's events must be exactly their own 20, RESERVED before
  // CONFIRMED for every order.
  {
    const perUser = [];
    for (let u = 0; u < M8_USERS; u++) {
      const userId = `m8-user-${u}`;
      const sku = await tracker.createSku(db, M8_ORDERS_PER_USER);
      const token = await issueToken(userId);
      const { socket, received } = await connectSocket(gateway.url, token);
      sockets.push(socket);
      perUser.push({ userId, sku, token, socket, received });
    }

    for (const { sku, token } of perUser) {
      const result = await sendOrders(
        ordersUrl,
        sku,
        M8_ORDERS_PER_USER,
        token,
      );
      expectSame('M8 HTTP status counts', result.statusCounts, {
        202: M8_ORDERS_PER_USER,
      });
    }
    for (const { sku } of perUser) {
      await waitUntilSettled(db, sku, M8_ORDERS_PER_USER);
    }
    await waitFor(() =>
      perUser.every(
        ({ received }) => received.length >= M8_ORDERS_PER_USER * 2,
      ),
    );

    const stray = [];
    for (const { userId, sku, received } of perUser) {
      const rows = await db.query('SELECT id FROM orders WHERE sku = $1', [
        sku,
      ]);
      const ownIds = new Set(rows.rows.map((row) => row.id));
      for (const event of received) {
        if (!ownIds.has(event.orderId)) {
          stray.push({ userId, orderId: event.orderId });
        }
      }
      expectSame(
        `M8 ${userId} event count`,
        received.length,
        M8_ORDERS_PER_USER * 2,
      );
      const byOrder = new Map();
      for (const event of received) {
        const statuses = byOrder.get(event.orderId) ?? [];
        statuses.push(event.status);
        byOrder.set(event.orderId, statuses);
      }
      expectSame(
        `M8 ${userId} orders covered`,
        byOrder.size,
        M8_ORDERS_PER_USER,
      );
      for (const [orderId, statuses] of byOrder) {
        expectSame(`M8 ${userId} ${orderId} statuses`, statuses, [
          'RESERVED',
          'CONFIRMED',
        ]);
        expectSame(
          `M8 ${userId} ${orderId} is an own order`,
          ownIds.has(orderId),
          true,
        );
      }
    }
    expectSame('M8 stray events', stray.length, 0);
    console.log(
      JSON.stringify({
        run: 'm8',
        users: M8_USERS,
        ordersPerUser: M8_ORDERS_PER_USER,
        eventsPerUser: M8_ORDERS_PER_USER * 2,
        stray: stray.length,
      }),
    );
    for (const { socket } of perUser) {
      socket.close();
      await waitClosed(socket);
    }
  }

  // M9: 100 sockets of one user watch one order. Every socket gets the
  // same two payloads; the number reported is how far behind the slowest
  // socket finished.
  {
    const sku = await tracker.createSku(db, 1);
    const token = await issueToken('m9-tabs');
    const clients = [];
    for (let i = 0; i < M9_SOCKETS; i++) {
      const client = await connectSocket(gateway.url, token);
      sockets.push(client.socket);
      clients.push(client);
    }

    const postAt = Date.now();
    const res = await postJson(ordersUrl, token, { sku, quantity: 1 });
    const orderId = (await res.json()).id;
    expectSame('M9 HTTP status', res.status, 202);
    await waitUntilSettled(db, sku, 1);
    await waitFor(() => clients.every(({ received }) => received.length >= 2));

    let lastArrival = 0;
    for (const { received } of clients) {
      expectSame('M9 event count', received.length, 2);
      expectSame(
        'M9 statuses',
        received.map((event) => event.status),
        ['RESERVED', 'CONFIRMED'],
      );
      expectSame(
        'M9 order id',
        received.every((event) => event.orderId === orderId),
        true,
      );
      lastArrival = Math.max(lastArrival, received[1].at);
    }
    // The RESERVED and the CONFIRMED envelope each carry their own
    // occurredAt. What must match is the payload pair across sockets:
    // every tab of the user saw the exact same two events.
    const signature = ({ received }) =>
      received.map((event) => [event.orderId, event.status, event.occurredAt]);
    expectSame(
      'M9 payloads identical across sockets',
      new Set(clients.map(signature).map((entries) => JSON.stringify(entries)))
        .size,
      1,
    );
    console.log(
      JSON.stringify({
        run: 'm9',
        sockets: M9_SOCKETS,
        orderId,
        lastArrivalMs: lastArrival - postAt,
      }),
    );
    for (const { socket } of clients) {
      socket.close();
    }
    await waitFor(() => clients.every(({ socket }) => !socket.connected));
  }

  // The exclusive queue closes with the gateway connection. Restarting
  // the gateway gives it a new queue for subsequent order updates.
  {
    const sku = await tracker.createSku(db, M10_AMOUNT);
    const token = await issueToken('m10-off');
    const original = await connectSocket(gateway.url, token);
    sockets.push(original.socket);

    // The gateway is down before the first order goes in. The old socket
    // is awaited until it is gone, and no event of the batch can reach it.
    await stopApp(gateway.child);
    gateway = undefined;
    await waitClosed(original.socket);

    const result = await sendOrders(ordersUrl, sku, M10_AMOUNT, token);
    expectSame('M10 HTTP status counts', result.statusCounts, {
      202: M10_AMOUNT,
    });
    const settled = await waitUntilSettled(db, sku, M10_AMOUNT);
    expectSame(
      'M10 orders settled while the gateway was off',
      settled.confirmed,
      M10_AMOUNT,
    );
    // The old socket is closed and its event count is final. The user of
    // this batch owns no other order, and every event of the socket
    // belongs to the batch.
    const originalClientEvents = original.received.length;
    expectSame(
      'M10 events the original client received',
      originalClientEvents,
      0,
    );

    gateway = await startGateway();
    const fresh = await connectSocket(gateway.url, token);
    sockets.push(fresh.socket);
    const idleDeadline = Date.now() + M10_IDLE_MS;
    while (Date.now() < idleDeadline) {
      await sleep(10);
    }
    expectSame(
      'M10 events the fresh client received',
      fresh.received.length,
      0,
    );
    console.log(
      JSON.stringify({
        run: 'm10',
        amount: M10_AMOUNT,
        settledWhileOff: settled.confirmed,
        originalClientEvents,
        freshClientEvents: fresh.received.length,
      }),
    );
    fresh.socket.close();
    await waitClosed(fresh.socket);
  }
} catch (error) {
  // An error in the cleanup below would replace this one.
  console.error(error);
  process.exitCode = 1;
} finally {
  for (const socket of sockets) {
    socket.close();
  }
  if (gateway !== undefined) await stopApp(gateway.child);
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
