import type { NestExpressApplication } from '@nestjs/platform-express';
import { Test } from '@nestjs/testing';
import type { Channel, ChannelModel } from 'amqplib';
import { TOKEN_ISSUER } from '@shopflow/auth';
import { createPinoLogger, PinoNestLogger } from '@shopflow/common';
import {
  closeRabbit,
  connectRabbit,
  ORDER_CREATED_QUEUE,
  readRabbitOptions,
} from '@shopflow/messaging';
import { randomUUID } from 'node:crypto';
import { SignJWT } from 'jose';
import request from 'supertest';
import { DataSource } from 'typeorm';
import { AppModule } from './../src/app.module.js';
import { configureHttp } from './../src/http/configure-http.js';
import { OrderEventPublisher } from './../src/orders/order-event-publisher.js';
import { OrdersRepository } from './../src/orders/orders.repository.js';
import { PINO_LOGGER } from './../src/observability/tokens.js';

const UUID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

// The stocked sku the 404 case must leave untouched. A dev database can
// already hold this sku. The seed snapshots whatever state it finds and
// the test asserts that state survives the request unchanged.
const OLD_FIXED_SKU = 'NOPE-DOES-NOT-EXIST';

// Postgres reports a duplicate key as unique_violation (SQLSTATE 23505).
const isUniqueViolation = (error: unknown): boolean =>
  typeof error === 'object' &&
  error !== null &&
  (error as { code?: unknown }).code === '23505';

/**
 * DeadPublisher stands in for a broker that rejects every publish. The
 * 503 path can then be exercised without breaking a real connection on
 * purpose.
 */
class DeadPublisher {
  readonly brokerState = 'up';
  async start(): Promise<void> {}
  async onApplicationShutdown(): Promise<void> {}
  async publish(): Promise<void> {
    throw new Error('stub broker refused the publish');
  }
}

// Every test books its own SKU, and afterAll deletes only the orders and
// stock rows of these fixtures, never the MUG-01 seed.
describe('POST /orders against the compose stack', () => {
  let app: NestExpressApplication;
  let dataSource: DataSource;
  let broker: ChannelModel;
  let queueChannel: Channel;
  const fixtures: string[] = [];
  const lines: Record<string, unknown>[] = [];

  beforeAll(async () => {
    process.loadEnvFile('.env');
    const sink = {
      write: (line: string) => {
        lines.push(JSON.parse(line) as Record<string, unknown>);
      },
    };
    const logger = createPinoLogger('order-service', 'debug', sink);
    // The real publisher publishes into the compose RabbitMQ. The queue
    // reader below fetches what each POST left there.
    app = await Test.createTestingModule({ imports: [AppModule] })
      .overrideProvider(PINO_LOGGER)
      .useValue(logger)
      .compile()
      .then((moduleFixture) =>
        moduleFixture.createNestApplication<NestExpressApplication>({
          bodyParser: false,
        }),
      );
    // The lines Nest writes itself, such as an unhandled exception, land in
    // the same sink as the lines of the app.
    app.useLogger(new PinoNestLogger(logger));
    configureHttp(app);
    await app.init();
    dataSource = app.get(DataSource);
    await app.get(OrderEventPublisher).start();

    broker = await connectRabbit(readRabbitOptions((key) => process.env[key]));
    queueChannel = await broker.createChannel();
    // The tests below count the messages a POST leaves in the worker
    // queue. The purge clears events an earlier run may have left there.
    // This suite must not run while an inventory-worker is consuming the
    // queue.
    await queueChannel.purgeQueue(ORDER_CREATED_QUEUE);
  });

  afterAll(async () => {
    await dataSource.query('DELETE FROM orders WHERE sku = ANY($1)', [
      fixtures,
    ]);
    await dataSource.query('DELETE FROM stock_items WHERE sku = ANY($1)', [
      fixtures,
    ]);
    await closeRabbit(broker);
    // Closing the app runs the publisher's shutdown hook.
    await app.close();
  });

  beforeEach(() => {
    lines.length = 0;
  });

  // Cleanup covers only rows this suite inserted. The sku joins the
  // fixture list after the insert resolves, and a sku that already
  // existed in the database is never deleted.
  const createStock = (sku: string, available: number) =>
    dataSource
      .query('INSERT INTO stock_items (sku, available) VALUES ($1, $2)', [
        sku,
        available,
      ])
      .then(() => {
        fixtures.push(sku);
      });

  const own = (reqId: string) => lines.filter((line) => line.reqId === reqId);

  const stockOf = async (sku: string) => {
    const rows: { available: number }[] = await dataSource.query(
      'SELECT available FROM stock_items WHERE sku = $1',
      [sku],
    );
    return rows[0]?.available;
  };

  const ordersOf = async (sku: string) => {
    return dataSource.query(
      'SELECT id, sku, quantity, status FROM orders WHERE sku = $1',
      [sku],
    );
  };

  const checkout = (body: object, reqId?: string, token?: string) => {
    const req = request(app.getHttpServer()).post('/orders');
    const withId = reqId === undefined ? req : req.set('x-request-id', reqId);
    const withAuth =
      token === undefined
        ? withId
        : withId.set('Authorization', `Bearer ${token}`);
    return withAuth.send(body);
  };

  const getOrder = (id: string, token?: string) => {
    const req = request(app.getHttpServer()).get(`/orders/${id}`);
    return token === undefined
      ? req
      : req.set('Authorization', `Bearer ${token}`);
  };

  const aliceToken = () => userToken('alice');
  const bobToken = () => userToken('bob');

  // userToken signs with the same HS256 secret the app reads from .env.
  // The ten-minute expiry keeps a test run inside the token's lifetime.
  const userToken = (sub: string, expOffsetSeconds = 600): Promise<string> =>
    new SignJWT({})
      .setProtectedHeader({ alg: 'HS256' })
      .setIssuer(TOKEN_ISSUER)
      .setSubject(sub)
      .setExpirationTime(Math.floor(Date.now() / 1000) + expOffsetSeconds)
      .sign(new TextEncoder().encode(process.env.JWT_SECRET ?? ''));

  // rawCheckout sends the body string verbatim under the JSON content
  // type. Supertest serializes an object argument, and an object literal
  // cannot carry an own __proto__ key. Payloads that abuse such keys have
  // to be handed over as the exact bytes the client would put on the
  // wire.
  const rawCheckout = (body: string, reqId: string, token: string) =>
    request(app.getHttpServer())
      .post('/orders')
      .set('Content-Type', 'application/json')
      .set('x-request-id', reqId)
      .set('Authorization', `Bearer ${token}`)
      .send(body);

  // takeQueueMessage removes one message from the worker queue. A later
  // test therefore never sees an earlier test's event. false means the
  // queue was empty. Tests that must not publish assert exactly that.
  const takeQueueMessage = async () =>
    queueChannel.get(ORDER_CREATED_QUEUE, { noAck: true });

  // Seeds a stocked sku with a confirmed order, the state a leaked
  // checkout would leave behind. Cleanup registers the sku only when the
  // insert created the row. A sku already present in the database belongs
  // to whoever stored it, and the seed then just reports the existing
  // state.
  const seedOldFixedSku = async (): Promise<{
    available: number;
    orders: unknown[];
  }> => {
    try {
      await dataSource.query(
        'INSERT INTO stock_items (sku, available) VALUES ($1, $2)',
        [OLD_FIXED_SKU, 3],
      );
    } catch (error) {
      if (!isUniqueViolation(error)) {
        throw error;
      }
      return {
        available: await stockOf(OLD_FIXED_SKU),
        orders: await ordersOf(OLD_FIXED_SKU),
      };
    }
    fixtures.push(OLD_FIXED_SKU);
    await dataSource.query(
      'INSERT INTO orders (id, sku, quantity, status) VALUES ($1, $2, 1, $3)',
      [randomUUID(), OLD_FIXED_SKU, 'CONFIRMED'],
    );
    return {
      available: await stockOf(OLD_FIXED_SKU),
      orders: await ordersOf(OLD_FIXED_SKU),
    };
  };

  function nextSku(): string {
    return `E2E-${randomUUID().replaceAll('-', '').toUpperCase().slice(0, 8)}`;
  }

  it('accepts an order with 202, leaves the stock alone and publishes OrderCreated', async () => {
    const sku = nextSku();
    await createStock(sku, 10);

    const res = await checkout(
      { sku, quantity: 2 },
      'e2e-accept-1',
      await aliceToken(),
    ).expect(202);

    expect(res.body).toEqual({
      id: expect.stringMatching(UUID_PATTERN),
      sku,
      quantity: 2,
      status: 'PENDING',
    });
    expect(res.headers.location).toBe(`/orders/${res.body.id}`);
    expect(await ordersOf(sku)).toEqual([
      { id: res.body.id, sku, quantity: 2, status: 'PENDING' },
    ]);
    expect(await stockOf(sku)).toBe(10);

    const message = await takeQueueMessage();
    expect(message).not.toBe(false);
    if (message !== false) {
      expect(message.properties.type).toBe('order.created');
      expect(message.properties.contentType).toBe('application/json');
      // persistent messages are delivered with deliveryMode 2.
      expect(message.properties.deliveryMode).toBe(2);
      const envelope = JSON.parse(message.content.toString('utf8')) as {
        event: string;
        version: number;
        id: string;
        occurredAt: string;
        data: { orderId: string; sku: string; quantity: number };
      };
      expect(envelope).toMatchObject({
        event: 'order.created',
        version: 1,
        data: { orderId: res.body.id, sku, quantity: 2 },
      });

      // The publish call's start line carries the event id. The service's
      // log ties to the worker's reserve line for the same envelope
      // through that id.
      await vi.waitFor(() =>
        expect(own('e2e-accept-1').at(-1)?.msg).toBe('request completed'),
      );
      const publishLine = own('e2e-accept-1').find(
        (line) => line.op === 'orders.publish' && line.phase === 'start',
      );
      expect(publishLine).toMatchObject({
        params: { eventId: envelope.id },
      });
    }
  });

  it('answers 404 with SKU_NOT_FOUND for an unknown sku and publishes nothing', async () => {
    const seeded = await seedOldFixedSku();
    const sku = nextSku();
    const preexisting = await dataSource.query(
      'SELECT sku FROM stock_items WHERE sku = $1',
      [sku],
    );
    expect(preexisting).toEqual([]);

    const res = await checkout(
      { sku, quantity: 1 },
      'e2e-unknown-1',
      await aliceToken(),
    ).expect(404);

    expect(res.body).toMatchObject({
      statusCode: 404,
      code: 'SKU_NOT_FOUND',
    });
    expect(await ordersOf(sku)).toEqual([]);
    expect(await ordersOf(OLD_FIXED_SKU)).toEqual(seeded.orders);
    expect(await stockOf(OLD_FIXED_SKU)).toBe(seeded.available);
    expect(await takeQueueMessage()).toBe(false);
  });

  it('rejects every invalid payload with 400 and touches nothing', async () => {
    const sku = nextSku();
    await createStock(sku, 5);
    const invalidBodies = [
      { quantity: 1 },
      { sku },
      { sku: 'mug-01', quantity: 1 },
      { sku: 'MUG 01', quantity: 1 },
      { sku, quantity: '2' },
      { sku, quantity: 0 },
      { sku, quantity: 101 },
      { sku, quantity: 1, extra: true },
    ];

    for (const body of invalidBodies) {
      await checkout(body, undefined, await aliceToken()).expect(400);
    }

    expect(await stockOf(sku)).toBe(5);
    expect(await ordersOf(sku)).toEqual([]);
    expect(await takeQueueMessage()).toBe(false);
  });

  it('answers 400 when the body carries own keys besides sku and quantity', async () => {
    const sku = nextSku();
    await createStock(sku, 10);
    const pollutedBodies = [
      `{"sku":"${sku}","quantity":2,"constructor":"spoofed"}`,
      `{"sku":"${sku}","quantity":2,"__proto__":{"status":"CONFIRMED"}}`,
      `{"sku":"${sku}","quantity":2,"toString":"spoofed"}`,
    ];

    for (const [index, body] of pollutedBodies.entries()) {
      const reqId = `e2e-pollute-${index + 1}`;
      const res = await rawCheckout(body, reqId, await aliceToken()).expect(
        400,
      );
      expect(res.headers['x-request-id']).toBe(reqId);
      expect(res.body).toMatchObject({
        statusCode: 400,
        message: 'body must carry exactly sku and quantity',
      });
    }

    expect(await stockOf(sku)).toBe(10);
    expect(await ordersOf(sku)).toEqual([]);
    expect(await takeQueueMessage()).toBe(false);
  });

  it('answers 400 with the client request id for a body the parser cannot read', async () => {
    const res = await request(app.getHttpServer())
      .post('/orders')
      .set('Content-Type', 'application/json')
      .set('x-request-id', 'e2e-broken-json-1')
      .set('Authorization', `Bearer ${await aliceToken()}`)
      .send('{"sku":"MUG-01","quantity"')
      .expect(400);

    expect(res.headers['x-request-id']).toBe('e2e-broken-json-1');
    await vi.waitFor(() =>
      expect(own('e2e-broken-json-1').at(-1)?.msg).toBe('request completed'),
    );
    expect(own('e2e-broken-json-1').map((line) => line.msg)).toEqual([
      'request started',
      'request completed',
    ]);
    expect(own('e2e-broken-json-1').at(-1)).toMatchObject({
      status: 400,
      path: '/orders',
    });
    expect(await takeQueueMessage()).toBe(false);
  });

  it.each([
    {
      reason: 'a body over the size limit',
      status: 413,
      headers: { 'Content-Type': 'application/json' },
      body: 'x'.repeat(200_000),
    },
    {
      reason: 'an unknown charset',
      status: 415,
      headers: { 'Content-Type': 'application/json; charset=foo' },
      body: '{}',
    },
    {
      reason: 'a body that is not gzip',
      status: 400,
      headers: {
        'Content-Type': 'application/json',
        'Content-Encoding': 'gzip',
      },
      body: 'not gzip',
    },
  ])(
    'answers $status to $reason without an error line',
    async ({ status, headers, body }) => {
      const reqId = `e2e-parser-${randomUUID()}`;
      await request(app.getHttpServer())
        .post('/orders')
        .set(headers)
        .set('x-request-id', reqId)
        .send(body)
        .expect(status);

      await vi.waitFor(() =>
        expect(own(reqId).at(-1)?.msg).toBe('request completed'),
      );
      expect(own(reqId).map((line) => line.msg)).toEqual([
        'request started',
        'request completed',
      ]);
      expect(own(reqId).at(-1)).toMatchObject({ level: 30, status });
    },
  );

  describe('GET /orders/:id', () => {
    it('answers 500 and logs the failure once when the query fails', async () => {
      const reqId = `e2e-find-${randomUUID()}`;
      const find = vi
        .spyOn(app.get(OrdersRepository), 'find')
        .mockRejectedValueOnce(new Error('connection lost'));
      try {
        await getOrder(randomUUID(), await aliceToken())
          .set('x-request-id', reqId)
          .expect(500);
      } finally {
        find.mockRestore();
      }

      await vi.waitFor(() =>
        expect(own(reqId).at(-1)?.msg).toBe('request completed'),
      );
      const errors = own(reqId).filter((line) => line.level === 50);
      expect(errors).toHaveLength(1);
      expect(errors[0]).toMatchObject({
        op: 'orders.find',
        err: { stack: expect.stringContaining('connection lost') },
      });
    });

    it('returns the stored order with its current status', async () => {
      const sku = nextSku();
      await createStock(sku, 5);
      const res = await checkout(
        { sku, quantity: 1 },
        'e2e-get-1',
        await aliceToken(),
      ).expect(202);
      const orderId = res.body.id as string;
      await takeQueueMessage();

      const got = await getOrder(orderId, await aliceToken()).expect(200);

      expect(got.body).toEqual({
        id: orderId,
        sku,
        quantity: 1,
        status: 'PENDING',
      });
    });

    it('finds the order when the id is written in upper case', async () => {
      const sku = nextSku();
      await createStock(sku, 5);
      const res = await checkout(
        { sku, quantity: 1 },
        'e2e-get-2',
        await aliceToken(),
      ).expect(202);
      const orderId = res.body.id as string;
      await takeQueueMessage();

      const got = await getOrder(
        orderId.toUpperCase(),
        await aliceToken(),
      ).expect(200);

      expect(got.body).toMatchObject({ id: orderId, status: 'PENDING' });
    });

    it('answers 404 with ORDER_NOT_FOUND for an unknown id', async () => {
      const unknown = randomUUID();
      const res = await getOrder(unknown, await aliceToken()).expect(404);

      expect(res.body).toMatchObject({
        statusCode: 404,
        code: 'ORDER_NOT_FOUND',
      });
    });

    it('answers 400 with INVALID_ORDER_ID when the id is not a UUID', async () => {
      const res = await getOrder('order-42', await aliceToken()).expect(400);

      expect(res.body).toMatchObject({
        statusCode: 400,
        code: 'INVALID_ORDER_ID',
      });
    });

    it('answers 404 with ORDER_NOT_FOUND when another user reads the order', async () => {
      const sku = nextSku();
      await createStock(sku, 5);
      const res = await checkout(
        { sku, quantity: 1 },
        'e2e-get-other',
        await aliceToken(),
      ).expect(202);
      const orderId = res.body.id as string;
      await takeQueueMessage();

      const got = await getOrder(orderId, await bobToken()).expect(404);
      expect(got.body).toMatchObject({
        statusCode: 404,
        code: 'ORDER_NOT_FOUND',
      });
      // The owner still reads it, so the 404 comes from the ownership
      // filter and not from a broken lookup.
      await getOrder(orderId, await aliceToken()).expect(200);
    });

    it('answers 404 for an order row seeded directly without an owner', async () => {
      const sku = nextSku();
      await createStock(sku, 5);
      const seededId = randomUUID();
      await dataSource.query(
        'INSERT INTO orders (id, sku, quantity, status) VALUES ($1, $2, 1, $3)',
        [seededId, sku, 'CONFIRMED'],
      );

      const got = await getOrder(seededId, await aliceToken()).expect(404);
      expect(got.body).toMatchObject({ code: 'ORDER_NOT_FOUND' });
    });

    it('answers 404 for an order row seeded directly for another user', async () => {
      const sku = nextSku();
      await createStock(sku, 5);
      const seededId = randomUUID();
      await dataSource.query(
        'INSERT INTO orders (id, sku, quantity, user_id, status) VALUES ($1, $2, 1, $3, $4)',
        [seededId, sku, 'bob', 'CONFIRMED'],
      );

      const got = await getOrder(seededId, await aliceToken()).expect(404);
      expect(got.body).toMatchObject({ code: 'ORDER_NOT_FOUND' });
    });
  });

  describe('user token', () => {
    it('answers 401 with MISSING_USER_TOKEN when the Authorization header is absent', async () => {
      const sku = nextSku();
      await createStock(sku, 5);

      const res = await checkout({ sku, quantity: 1 }, 'e2e-no-auth').expect(
        401,
      );

      expect(res.body).toMatchObject({
        statusCode: 401,
        code: 'MISSING_USER_TOKEN',
      });
      expect(await ordersOf(sku)).toEqual([]);
      expect(await takeQueueMessage()).toBe(false);
    });

    it('answers 401 with INVALID_USER_TOKEN for a token that fails verification', async () => {
      const res = await checkout(
        { sku: 'MUG-01', quantity: 1 },
        'e2e-bad-token',
        'not-a-jwt',
      ).expect(401);

      expect(res.body).toMatchObject({
        statusCode: 401,
        code: 'INVALID_USER_TOKEN',
      });
    });

    it('answers 401 for an expired token', async () => {
      const expired = await userToken('alice', -60);
      const res = await checkout(
        { sku: 'MUG-01', quantity: 1 },
        'e2e-expired-token',
        expired,
      ).expect(401);

      expect(res.body).toMatchObject({ code: 'INVALID_USER_TOKEN' });
    });

    it('answers 401 for a GET without a token', async () => {
      const res = await getOrder(randomUUID()).expect(401);
      expect(res.body).toMatchObject({ code: 'MISSING_USER_TOKEN' });
    });

    it('stores the token subject as the order owner', async () => {
      const sku = nextSku();
      await createStock(sku, 5);
      const res = await checkout(
        { sku, quantity: 1 },
        'e2e-owner',
        await bobToken(),
      ).expect(202);
      await takeQueueMessage();

      const rows: { user_id: string | null }[] = await dataSource.query(
        'SELECT user_id FROM orders WHERE id = $1',
        [res.body.id],
      );
      expect(rows[0]?.user_id).toBe('bob');
    });
  });

  describe('with a publisher the broker refuses', () => {
    let failingApp: NestExpressApplication;
    let failingDataSource: DataSource;
    const failingFixtures: string[] = [];

    beforeAll(async () => {
      const sink = {
        write: (line: string) => {
          lines.push(JSON.parse(line) as Record<string, unknown>);
        },
      };
      failingApp = await Test.createTestingModule({ imports: [AppModule] })
        .overrideProvider(PINO_LOGGER)
        .useValue(createPinoLogger('order-service', 'debug', sink))
        .overrideProvider(OrderEventPublisher)
        .useClass(DeadPublisher)
        .compile()
        .then((moduleFixture) =>
          moduleFixture.createNestApplication<NestExpressApplication>({
            bodyParser: false,
          }),
        );
      configureHttp(failingApp);
      await failingApp.init();
      failingDataSource = failingApp.get(DataSource);
    });

    afterAll(async () => {
      await failingDataSource.query('DELETE FROM orders WHERE sku = ANY($1)', [
        failingFixtures,
      ]);
      await failingDataSource.query(
        'DELETE FROM stock_items WHERE sku = ANY($1)',
        [failingFixtures],
      );
      await failingApp.close();
    });

    it('answers 503 with ORDER_EVENT_NOT_PUBLISHED and keeps the order PENDING', async () => {
      const sku = nextSku();
      await failingDataSource.query(
        'INSERT INTO stock_items (sku, available) VALUES ($1, $2)',
        [sku, 10],
      );
      failingFixtures.push(sku);

      const res = await request(failingApp.getHttpServer())
        .post('/orders')
        .set('Authorization', `Bearer ${await aliceToken()}`)
        .send({ sku, quantity: 1 })
        .expect(503);

      expect(res.body).toMatchObject({
        statusCode: 503,
        code: 'ORDER_EVENT_NOT_PUBLISHED',
        orderId: expect.stringMatching(UUID_PATTERN),
      });
      const stored: { status: string }[] = await failingDataSource.query(
        'SELECT status FROM orders WHERE id = $1',
        [res.body.orderId],
      );
      expect(stored[0]?.status).toBe('PENDING');
    });
  });
});
