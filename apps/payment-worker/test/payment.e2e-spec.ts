import { Test } from '@nestjs/testing';
import type { ChannelModel, ConfirmChannel } from 'amqplib';
import { createPinoLogger, readPostgresOptions } from '@shopflow/common';
import {
  InventoryReserved,
  type InventoryReservedData,
} from '@shopflow/contracts';
import {
  assertTopology,
  closeRabbit,
  connectRabbit,
  INVENTORY_RESERVED_QUEUE,
  publishEvent,
  readRabbitOptions,
} from '@shopflow/messaging';
import { randomUUID } from 'node:crypto';
import { DataSource } from 'typeorm';
import { AppModule } from './../src/app.module.js';
import { PINO_LOGGER } from './../src/observability/tokens.js';
import { InventoryReservedConsumer } from './../src/payment/inventory-reserved.consumer.js';
import { SimulatedPayment } from './../src/payment/simulated-payment.js';

const lines: Record<string, unknown>[] = [];
const fixtures: string[] = [];
const sink = {
  write: (line: string) => {
    lines.push(JSON.parse(line) as Record<string, unknown>);
  },
};

describe('payment-worker against the compose stack', () => {
  let fixtureDb: DataSource;
  let broker: ChannelModel;
  let publisherChannel: ConfirmChannel;

  const makeApp = async (payment: SimulatedPayment) => {
    const app = await Test.createTestingModule({
      imports: [AppModule],
    })
      .overrideProvider(PINO_LOGGER)
      .useValue(createPinoLogger('payment-worker', 'debug', sink))
      .overrideProvider(SimulatedPayment)
      .useValue(payment)
      .compile();
    await app.init();
    return app;
  };

  beforeAll(async () => {
    // The fixture connection lives for the whole suite. The worker app
    // under test brings its own pool and shuts it down with the app.
    process.loadEnvFile('.env');
    fixtureDb = new DataSource({
      ...readPostgresOptions((key) => {
        const value = process.env[key];
        if (value === undefined || value === '') {
          throw new Error(`${key} must be set to connect to Postgres`);
        }
        return value;
      }),
      entities: [],
    });
    await fixtureDb.initialize();

    broker = await connectRabbit(readRabbitOptions((key) => process.env[key]));
    publisherChannel = await broker.createConfirmChannel();
    await assertTopology(publisherChannel);
    // A suite running before this one may have left settled events in the
    // payment queue. Starting with an empty queue keeps every delivery in
    // these tests owned by the worker this suite starts.
    await publisherChannel.purgeQueue(INVENTORY_RESERVED_QUEUE);
  });

  afterAll(async () => {
    await fixtureDb.query('DELETE FROM orders WHERE sku = ANY($1)', [fixtures]);
    await fixtureDb.query('DELETE FROM stock_items WHERE sku = ANY($1)', [
      fixtures,
    ]);
    await fixtureDb.destroy();
    await publisherChannel.purgeQueue(INVENTORY_RESERVED_QUEUE);
    await closeRabbit(broker);
  });

  const createStock = async (sku: string, available: number) => {
    await fixtureDb.query(
      'INSERT INTO stock_items (sku, available) VALUES ($1, $2)',
      [sku, available],
    );
    fixtures.push(sku);
  };

  const createOrder = async (
    sku: string,
    quantity: number,
    status: string,
  ): Promise<string> => {
    const id = randomUUID();
    await fixtureDb.query(
      'INSERT INTO orders (id, sku, quantity, status) VALUES ($1, $2, $3, $4)',
      [id, sku, quantity, status],
    );
    return id;
  };

  // A RESERVED order carries stock the reservation already took. The
  // fixture deducts it by hand, because no inventory worker runs here.
  const deductStock = async (sku: string, quantity: number) => {
    await fixtureDb.query(
      'UPDATE stock_items SET available = available - $2 WHERE sku = $1',
      [sku, quantity],
    );
  };

  const statusOf = async (orderId: string): Promise<string | undefined> => {
    const rows: { status: string }[] = await fixtureDb.query(
      'SELECT status FROM orders WHERE id = $1',
      [orderId],
    );
    return rows[0]?.status;
  };

  const stockOf = async (sku: string): Promise<number> => {
    const rows: { available: number }[] = await fixtureDb.query(
      'SELECT available FROM stock_items WHERE sku = $1',
      [sku],
    );
    return rows[0].available;
  };

  const own = (reqId: string) => lines.filter((line) => line.reqId === reqId);

  function nextSku(): string {
    return `E2E-${randomUUID().replaceAll('-', '').toUpperCase().slice(0, 8)}`;
  }

  const publishReserved = async (
    data: InventoryReservedData,
  ): Promise<string> => {
    const envelope = InventoryReserved.envelope(data);
    await publishEvent(publisherChannel, envelope);
    return envelope.id;
  };

  it('confirms a reserved order after a successful charge', async () => {
    const app = await makeApp(
      new SimulatedPayment({ delayMs: 0, fails: false }),
    );
    lines.length = 0;
    await app.get(InventoryReservedConsumer).start();
    try {
      const sku = nextSku();
      await createStock(sku, 5);
      await deductStock(sku, 2);
      const orderId = await createOrder(sku, 2, 'RESERVED');
      const eventId = await publishReserved({ orderId, sku, quantity: 2 });

      await vi.waitFor(async () =>
        expect(await statusOf(orderId)).toBe('CONFIRMED'),
      );
      expect(await stockOf(sku)).toBe(3);

      const done = own(eventId).find(
        (line) => line.phase === 'end' && line.op === 'payment.settle',
      );
      expect(done).toMatchObject({
        outcome: 'confirmed',
        ms: expect.any(Number),
      });
      const charge = own(eventId).find(
        (line) => line.phase === 'start' && line.op === 'payment.charge',
      );
      expect(charge).toMatchObject({ params: { orderId } });
    } finally {
      await app.close();
    }
  });

  it('declines, marks PAYMENT_FAILED and returns the stock', async () => {
    const app = await makeApp(
      new SimulatedPayment({ delayMs: 0, fails: true }),
    );
    lines.length = 0;
    await app.get(InventoryReservedConsumer).start();
    try {
      const sku = nextSku();
      await createStock(sku, 5);
      await deductStock(sku, 2);
      const orderId = await createOrder(sku, 2, 'RESERVED');
      const eventId = await publishReserved({ orderId, sku, quantity: 2 });

      await vi.waitFor(async () =>
        expect(await statusOf(orderId)).toBe('PAYMENT_FAILED'),
      );
      expect(await stockOf(sku)).toBe(5);

      const done = own(eventId).find(
        (line) => line.phase === 'end' && line.op === 'payment.settle',
      );
      expect(done).toMatchObject({ outcome: 'declined' });
      const failed = own(eventId).find(
        (line) => line.phase === 'error' && line.op === 'payment.charge',
      );
      expect(failed).toMatchObject({ err: { name: 'SimulatedPaymentError' } });
    } finally {
      await app.close();
    }
  });

  it('skips a redelivery whose order is not RESERVED anymore', async () => {
    const app = await makeApp(
      new SimulatedPayment({ delayMs: 0, fails: false }),
    );
    lines.length = 0;
    await app.get(InventoryReservedConsumer).start();
    try {
      const sku = nextSku();
      await createStock(sku, 5);
      const orderId = await createOrder(sku, 1, 'CONFIRMED');
      const eventId = await publishReserved({ orderId, sku, quantity: 1 });

      await vi.waitFor(() =>
        expect(
          own(eventId).some(
            (line) => line.phase === 'end' && line.outcome === 'skipped',
          ),
        ).toBe(true),
      );
      expect(await statusOf(orderId)).toBe('CONFIRMED');
      expect(await stockOf(sku)).toBe(5);
    } finally {
      await app.close();
    }
  });
});
