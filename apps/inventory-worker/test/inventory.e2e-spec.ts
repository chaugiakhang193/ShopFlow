import type { INestApplicationContext } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import type { ChannelModel, ConfirmChannel } from 'amqplib';
import { createPinoLogger } from '@shopflow/common';
import { OrderCreated } from '@shopflow/contracts';
import {
  assertTopology,
  closeRabbit,
  connectRabbit,
  INVENTORY_RESERVED_QUEUE,
  INVENTORY_RESERVED_ROUTING_KEY,
  ORDERS_EXCHANGE,
  publishEvent,
  readRabbitOptions,
} from '@shopflow/messaging';
import { randomUUID } from 'node:crypto';
import { DataSource } from 'typeorm';
import { AppModule } from './../src/app.module.js';
import { OrderCreatedConsumer } from './../src/inventory/order-created.consumer.js';
import { PINO_LOGGER } from './../src/observability/tokens.js';

const lines: Record<string, unknown>[] = [];
const fixtures: string[] = [];
const UUID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

describe('inventory-worker against the compose stack', () => {
  let app: INestApplicationContext;
  let dataSource: DataSource;
  let broker: ChannelModel;
  let publisherChannel: ConfirmChannel;

  beforeAll(async () => {
    const sink = {
      write: (line: string) => {
        lines.push(JSON.parse(line) as Record<string, unknown>);
      },
    };
    // The compiled module IS the application context. TestingModule
    // extends NestApplicationContext, and init() boots TypeORM and the
    // shutdown hooks without ever creating an HTTP adapter.
    app = await Test.createTestingModule({
      imports: [AppModule],
    })
      .overrideProvider(PINO_LOGGER)
      .useValue(createPinoLogger('inventory-worker', 'debug', sink))
      .compile();
    await app.init();
    dataSource = app.get(DataSource);
    await app.get(OrderCreatedConsumer).start();

    // The publisher connection is the test's stand-in for order-service.
    // It shares the exchange the worker just declared.
    broker = await connectRabbit(readRabbitOptions((key) => process.env[key]));
    publisherChannel = await broker.createConfirmChannel();
    await assertTopology(publisherChannel);
  });

  afterAll(async () => {
    await dataSource.query('DELETE FROM orders WHERE sku = ANY($1)', [
      fixtures,
    ]);
    await dataSource.query('DELETE FROM stock_items WHERE sku = ANY($1)', [
      fixtures,
    ]);
    // The worker publishes real events into the payment queue. Clearing it
    // keeps them from reaching a payment worker started later.
    await publisherChannel.purgeQueue(INVENTORY_RESERVED_QUEUE);
    await closeRabbit(broker);
    // The shutdown hook closes the worker's channel and connection too.
    await app.close();
  });

  const createStock = async (sku: string, available: number) => {
    await dataSource.query(
      'INSERT INTO stock_items (sku, available) VALUES ($1, $2)',
      [sku, available],
    );
    fixtures.push(sku);
  };

  const createOrder = async (
    sku: string,
    quantity: number,
    status = 'PENDING',
  ): Promise<string> => {
    const id = randomUUID();
    await dataSource.query(
      'INSERT INTO orders (id, sku, quantity, status) VALUES ($1, $2, $3, $4)',
      [id, sku, quantity, status],
    );
    return id;
  };

  const statusOf = async (orderId: string): Promise<string | undefined> => {
    const rows: { status: string }[] = await dataSource.query(
      'SELECT status FROM orders WHERE id = $1',
      [orderId],
    );
    return rows[0]?.status;
  };

  const stockOf = async (sku: string): Promise<number> => {
    const rows: { available: number }[] = await dataSource.query(
      'SELECT available FROM stock_items WHERE sku = $1',
      [sku],
    );
    return rows[0].available;
  };

  const own = (reqId: string) => lines.filter((line) => line.reqId === reqId);

  function nextSku(): string {
    return `E2E-${randomUUID().replaceAll('-', '').toUpperCase().slice(0, 8)}`;
  }

  // Each test gets its own sink queue, bound at test time. The queue only
  // sees the events of its own test's reservation and never the events of
  // the tests that ran before it.
  const bindReservedSink = async (): Promise<string> => {
    const sink = await publisherChannel.assertQueue('', { exclusive: true });
    await publisherChannel.bindQueue(
      sink.queue,
      ORDERS_EXCHANGE,
      INVENTORY_RESERVED_ROUTING_KEY,
    );
    return sink.queue;
  };

  it('reserves the stock and marks the order RESERVED', async () => {
    const sku = nextSku();
    await createStock(sku, 5);
    const orderId = await createOrder(sku, 2);
    const envelope = OrderCreated.envelope({ orderId, sku, quantity: 2 });

    await publishEvent(publisherChannel, envelope);

    await vi.waitFor(async () =>
      expect(await statusOf(orderId)).toBe('RESERVED'),
    );
    expect(await stockOf(sku)).toBe(3);

    const done = own(envelope.id).find((line) => line.phase === 'end');
    expect(done).toMatchObject({
      op: 'inventory.reserve',
      outcome: 'reserved',
      ms: expect.any(Number),
    });
    await vi.waitFor(() =>
      expect(
        own(envelope.id).some(
          (line) => line.msg === 'inventory.reserve payload',
        ),
      ).toBe(true),
    );
  });

  it('marks OUT_OF_STOCK and leaves the stock alone when there is not enough left', async () => {
    const sku = nextSku();
    await createStock(sku, 1);
    const orderId = await createOrder(sku, 2);

    await publishEvent(
      publisherChannel,
      OrderCreated.envelope({ orderId, sku, quantity: 2 }),
    );

    await vi.waitFor(async () =>
      expect(await statusOf(orderId)).toBe('OUT_OF_STOCK'),
    );
    expect(await stockOf(sku)).toBe(1);
  });

  it('skips an event whose order is not PENDING anymore', async () => {
    const sku = nextSku();
    await createStock(sku, 5);
    const orderId = await createOrder(sku, 1, 'CONFIRMED');
    const envelope = OrderCreated.envelope({ orderId, sku, quantity: 1 });

    await publishEvent(publisherChannel, envelope);

    await vi.waitFor(() =>
      expect(
        own(envelope.id).some(
          (line) => line.phase === 'end' && line.outcome === 'skipped',
        ),
      ).toBe(true),
    );
    expect(await statusOf(orderId)).toBe('CONFIRMED');
    expect(await stockOf(sku)).toBe(5);
  });

  it('drops an invalid envelope and still processes the next valid one', async () => {
    const sku = nextSku();
    await createStock(sku, 5);
    const orderId = await createOrder(sku, 1);

    publisherChannel.publish(
      ORDERS_EXCHANGE,
      OrderCreated.event,
      Buffer.from('this is not json', 'utf8'),
      { contentType: 'application/json', type: 'order.created' },
    );
    const envelope = OrderCreated.envelope({ orderId, sku, quantity: 1 });
    await publishEvent(publisherChannel, envelope);

    await vi.waitFor(async () =>
      expect(await statusOf(orderId)).toBe('RESERVED'),
    );
    expect(await stockOf(sku)).toBe(4);
    expect(
      lines.some(
        (line) =>
          line.msg === 'invalid event envelope dropped' &&
          line.event === 'order.created',
      ),
    ).toBe(true);
  });

  it('publishes exactly one inventory.reserved event after the commit', async () => {
    const reservedQueue = await bindReservedSink();
    const sku = nextSku();
    await createStock(sku, 5);
    const orderId = await createOrder(sku, 2);
    const envelope = OrderCreated.envelope({ orderId, sku, quantity: 2 });

    await publishEvent(publisherChannel, envelope);

    await vi.waitFor(async () =>
      expect(await statusOf(orderId)).toBe('RESERVED'),
    );
    // The publish follows the commit. The event can land a tick after the
    // status change is visible.
    const fetched = await vi.waitFor(async () => {
      const message = await publisherChannel.get(reservedQueue, {
        noAck: true,
      });
      expect(message).not.toBe(false);
      return message as {
        content: Buffer;
        properties: { type: string; messageId: string };
      };
    });
    const payload = JSON.parse(fetched.content.toString('utf8')) as Record<
      string,
      unknown
    >;
    expect(payload).toMatchObject({
      event: 'inventory.reserved',
      version: 1,
      data: { orderId, sku, quantity: 2 },
    });
    expect(fetched.properties.type).toBe('inventory.reserved');
    expect(fetched.properties.messageId).toBe(payload.id);
    expect(payload.id).toMatch(UUID_PATTERN);

    const reply = await publisherChannel.checkQueue(reservedQueue);
    expect(reply.messageCount).toBe(0);
  });

  it('publishes no inventory.reserved event for OUT_OF_STOCK', async () => {
    const reservedQueue = await bindReservedSink();
    const sku = nextSku();
    await createStock(sku, 1);
    const orderId = await createOrder(sku, 2);

    await publishEvent(
      publisherChannel,
      OrderCreated.envelope({ orderId, sku, quantity: 2 }),
    );

    await vi.waitFor(async () =>
      expect(await statusOf(orderId)).toBe('OUT_OF_STOCK'),
    );
    const reply = await publisherChannel.checkQueue(reservedQueue);
    expect(reply.messageCount).toBe(0);
  });

  it('publishes no inventory.reserved event for a skipped delivery', async () => {
    const reservedQueue = await bindReservedSink();
    const sku = nextSku();
    await createStock(sku, 5);
    const orderId = await createOrder(sku, 1, 'CONFIRMED');

    await publishEvent(
      publisherChannel,
      OrderCreated.envelope({ orderId, sku, quantity: 1 }),
    );

    await vi.waitFor(() =>
      expect(
        lines.some(
          (line) => line.phase === 'end' && line.outcome === 'skipped',
        ),
      ).toBe(true),
    );
    const reply = await publisherChannel.checkQueue(reservedQueue);
    expect(reply.messageCount).toBe(0);
    expect(await statusOf(orderId)).toBe('CONFIRMED');
  });
});
