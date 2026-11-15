import type { NestExpressApplication } from '@nestjs/platform-express';
import { Test, TestingModule } from '@nestjs/testing';
import { randomUUID } from 'node:crypto';
import request from 'supertest';
import { DataSource } from 'typeorm';
import { AppModule } from './../src/app.module.js';
import { configureHttp } from './../src/http/configure-http.js';
import { createPinoLogger } from './../src/observability/pino-logger.js';
import { PINO_LOGGER } from './../src/observability/tokens.js';
import { SimulatedNotification } from './../src/orders/simulated-notification.js';
import { SimulatedPaymentError } from './../src/orders/simulated-payment.js';
import { SimulatedPayment } from './../src/orders/simulated-payment.js';

const UUID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

// The stocked sku the 404 case must leave untouched. A dev database can
// already hold this sku, so the seed snapshots whatever state it finds and
// the test asserts that state survives the checkout unchanged.
const OLD_FIXED_SKU = 'NOPE-DOES-NOT-EXIST';

// Postgres reports a duplicate key as unique_violation (SQLSTATE 23505).
const isUniqueViolation = (error: unknown): boolean =>
  typeof error === 'object' &&
  error !== null &&
  (error as { code?: unknown }).code === '23505';

// StubPayment answers instantly with a per-case outcome instead of reading
// the PAYMENT_* variables, so each test pins the payment behavior it needs.
class StubPayment {
  charges: string[] = [];
  private failure: Error | null = null;

  async charge(orderId: string): Promise<void> {
    if (this.failure !== null) {
      throw this.failure;
    }
    this.charges.push(orderId);
  }

  declines(): void {
    this.failure = new SimulatedPaymentError('stub declined the payment');
  }

  breaks(): void {
    this.failure = new Error('stub exploded before answering');
  }

  reset(): void {
    this.charges = [];
    this.failure = null;
  }
}

class StubNotification {
  sent: string[] = [];

  async send(orderId: string): Promise<void> {
    this.sent.push(orderId);
  }
}

// Every test books its own SKU, and afterAll deletes only the orders and
// stock rows of these fixtures, never the MUG-01 seed.
describe('POST /orders against the compose Postgres', () => {
  let app: NestExpressApplication;
  let dataSource: DataSource;
  const payment = new StubPayment();
  const notification = new StubNotification();
  const fixtures: string[] = [];
  const lines: Record<string, unknown>[] = [];

  beforeAll(async () => {
    const sink = {
      write: (line: string) => {
        lines.push(JSON.parse(line) as Record<string, unknown>);
      },
    };
    const moduleFixture: TestingModule = await Test.createTestingModule({
      imports: [AppModule],
    })
      .overrideProvider(PINO_LOGGER)
      .useValue(createPinoLogger('debug', sink))
      .overrideProvider(SimulatedPayment)
      .useValue(payment)
      .overrideProvider(SimulatedNotification)
      .useValue(notification)
      .compile();

    app = moduleFixture.createNestApplication<NestExpressApplication>({
      bodyParser: false,
    });
    configureHttp(app);
    await app.init();
    dataSource = app.get(DataSource);
  });

  afterAll(async () => {
    await dataSource.query('DELETE FROM orders WHERE sku = ANY($1)', [
      fixtures,
    ]);
    await dataSource.query('DELETE FROM stock_items WHERE sku = ANY($1)', [
      fixtures,
    ]);
    await app.close();
  });

  beforeEach(() => {
    lines.length = 0;
    payment.reset();
    notification.sent = [];
  });

  // Cleanup covers only rows this suite inserted: the sku joins the fixture
  // list after the insert resolves, so a sku that already existed in the
  // database is never deleted.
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
    return rows[0].available;
  };

  const ordersOf = async (sku: string) => {
    return dataSource.query(
      'SELECT id, sku, quantity, status FROM orders WHERE sku = $1',
      [sku],
    );
  };

  const checkout = (body: object, reqId?: string) => {
    const req = request(app.getHttpServer()).post('/orders');
    return (reqId === undefined ? req : req.set('x-request-id', reqId)).send(
      body,
    );
  };

  // rawCheckout sends the body string verbatim under the JSON content type.
  // Supertest serializes an object argument, and an object literal cannot
  // carry an own __proto__ key, so payloads that abuse such keys have to be
  // handed over as the exact bytes the client would put on the wire.
  const rawCheckout = (body: string, reqId: string) =>
    request(app.getHttpServer())
      .post('/orders')
      .set('Content-Type', 'application/json')
      .set('x-request-id', reqId)
      .send(body);

  // Seeds a stocked sku with a confirmed order, the state a leaked checkout
  // would leave behind. Cleanup registers the sku only when the insert
  // created the row; a sku already present in the database belongs to
  // whoever stored it, so the seed then just reports the existing state.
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

  it('confirms one order and takes the stock in the same transaction', async () => {
    const sku = nextSku();
    await createStock(sku, 10);

    const res = await checkout({ sku, quantity: 2 }, 'e2e-create-1').expect(
      201,
    );

    expect(res.body).toEqual({
      id: expect.stringMatching(UUID_PATTERN),
      sku,
      quantity: 2,
      status: 'CONFIRMED',
    });
    expect(await ordersOf(sku)).toEqual([
      { id: res.body.id, sku, quantity: 2, status: 'CONFIRMED' },
    ]);
    expect(await stockOf(sku)).toBe(8);
    expect(payment.charges).toEqual([res.body.id]);
    expect(notification.sent).toEqual([res.body.id]);
  });

  it('marks PAYMENT_FAILED, keeps the deduction and skips the notification when the payment declines', async () => {
    const sku = nextSku();
    await createStock(sku, 10);
    payment.declines();

    const res = await checkout({ sku, quantity: 2 }, 'e2e-decline-1').expect(
      502,
    );

    expect(res.body).toMatchObject({
      statusCode: 502,
      code: 'PAYMENT_FAILED',
      orderId: expect.stringMatching(UUID_PATTERN),
    });
    expect(await ordersOf(sku)).toEqual([
      {
        id: res.body.orderId,
        sku,
        quantity: 2,
        status: 'PAYMENT_FAILED',
      },
    ]);
    expect(await stockOf(sku)).toBe(8);
    expect(notification.sent).toEqual([]);

    await vi.waitFor(() =>
      expect(own('e2e-decline-1').at(-1)?.msg).toBe('request completed'),
    );
    const chargeFailed = own('e2e-decline-1').filter(
      (line) => line.msg === 'payment.charge failed',
    );
    expect(chargeFailed).toHaveLength(1);
    expect((chargeFailed[0] as { err: { stack: string } }).err.stack).toContain(
      'SimulatedPaymentError',
    );
    const ops = own('e2e-decline-1').map((line) => line.op);
    expect(ops).not.toContain('notification.send');
  });

  it('answers 404 with SKU_NOT_FOUND for an unknown sku', async () => {
    const seeded = await seedOldFixedSku();
    const sku = nextSku();
    const preexisting = await dataSource.query(
      'SELECT sku FROM stock_items WHERE sku = $1',
      [sku],
    );
    expect(preexisting).toEqual([]);

    const res = await checkout({ sku, quantity: 1 }, 'e2e-unknown-1').expect(
      404,
    );

    expect(res.body).toMatchObject({
      statusCode: 404,
      code: 'SKU_NOT_FOUND',
    });
    expect(await ordersOf(sku)).toEqual([]);
    expect(await ordersOf(OLD_FIXED_SKU)).toEqual(seeded.orders);
    expect(await stockOf(OLD_FIXED_SKU)).toBe(seeded.available);
    expect(payment.charges).toEqual([]);
  });

  it('answers 409 with INSUFFICIENT_STOCK when the stock is too low', async () => {
    const sku = nextSku();
    await createStock(sku, 1);

    const res = await checkout({ sku, quantity: 2 }, 'e2e-lowstock-1').expect(
      409,
    );

    expect(res.body).toMatchObject({
      statusCode: 409,
      code: 'INSUFFICIENT_STOCK',
    });
    expect(await ordersOf(sku)).toEqual([]);
    expect(await stockOf(sku)).toBe(1);
    expect(payment.charges).toEqual([]);
  });

  it('keeps the order PENDING and logs the failure once when the charge breaks unexpectedly', async () => {
    const sku = nextSku();
    await createStock(sku, 10);
    payment.breaks();

    await checkout({ sku, quantity: 2 }, 'e2e-charge-boom-1').expect(500);

    expect(await ordersOf(sku)).toEqual([
      {
        id: expect.stringMatching(UUID_PATTERN),
        sku,
        quantity: 2,
        status: 'PENDING',
      },
    ]);
    expect(await stockOf(sku)).toBe(8);

    await vi.waitFor(() =>
      expect(own('e2e-charge-boom-1').at(-1)?.msg).toBe('request completed'),
    );
    const boom = own('e2e-charge-boom-1').filter(
      (line) =>
        line.phase === 'error' &&
        (line.err as { message: string }).message ===
          'stub exploded before answering',
    );
    expect(boom).toHaveLength(1);
    expect(boom[0].op).toBe('payment.charge');
    expect(boom[0].reqId).toBe('e2e-charge-boom-1');
  });

  it('gives the last stock to one of two requests racing for the same sku', async () => {
    const sku = nextSku();
    await createStock(sku, 3);

    const [first, second] = await Promise.all([
      checkout({ sku, quantity: 2 }, 'e2e-race-1'),
      checkout({ sku, quantity: 2 }, 'e2e-race-2'),
    ]);
    expect([first.status, second.status].sort((a, b) => a - b)).toEqual([
      201, 409,
    ]);

    expect(await stockOf(sku)).toBe(1);
    expect(await ordersOf(sku)).toHaveLength(1);
    expect(payment.charges).toHaveLength(1);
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
      await checkout(body).expect(400);
    }

    expect(await stockOf(sku)).toBe(5);
    expect(await ordersOf(sku)).toEqual([]);
    expect(payment.charges).toEqual([]);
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
      const res = await rawCheckout(body, reqId).expect(400);
      expect(res.headers['x-request-id']).toBe(reqId);
      expect(res.body).toMatchObject({
        statusCode: 400,
        message: 'body must carry exactly sku and quantity',
      });
    }

    expect(await stockOf(sku)).toBe(10);
    expect(await ordersOf(sku)).toEqual([]);
    expect(payment.charges).toEqual([]);
  });

  it('answers 400 with the client request id for a body the parser cannot read', async () => {
    const res = await request(app.getHttpServer())
      .post('/orders')
      .set('Content-Type', 'application/json')
      .set('x-request-id', 'e2e-broken-json-1')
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
  });

  function nextSku(): string {
    return `E2E-${randomUUID().replaceAll('-', '').toUpperCase().slice(0, 8)}`;
  }
});
