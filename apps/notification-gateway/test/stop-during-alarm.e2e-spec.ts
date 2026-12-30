import type { INestApplicationContext } from '@nestjs/common';
import type { NestExpressApplication } from '@nestjs/platform-express';
import { Test } from '@nestjs/testing';
import type { ChannelModel, ConfirmChannel } from 'amqplib';
import { createPinoLogger } from '@shopflow/common';
import { InventoryReserved, OrderCreated } from '@shopflow/contracts';
import {
  assertTopology,
  closeRabbit,
  connectRabbit,
  INVENTORY_RESERVED_QUEUE,
  ORDER_CREATED_QUEUE,
  publishEvent,
  readRabbitOptions,
} from '@shopflow/messaging';
import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { DataSource } from 'typeorm';
import {
  clearMemoryAlarm,
  raiseMemoryAlarm,
} from '../../../libs/messaging/test/broker-alarm.js';
import { AppModule as InventoryAppModule } from '../../inventory-worker/src/app.module.js';
import { InventoryRepository } from '../../inventory-worker/src/inventory/inventory.repository.js';
import { OrderCreatedConsumer } from '../../inventory-worker/src/inventory/order-created.consumer.js';
import { PINO_LOGGER as INVENTORY_LOGGER } from '../../inventory-worker/src/observability/tokens.js';
import { AppModule as PaymentAppModule } from '../../payment-worker/src/app.module.js';
import { PINO_LOGGER as PAYMENT_LOGGER } from '../../payment-worker/src/observability/tokens.js';
import { InventoryReservedConsumer } from '../../payment-worker/src/payment/inventory-reserved.consumer.js';
import { PaymentRepository } from '../../payment-worker/src/payment/payment.repository.js';
import { AppModule as GatewayAppModule } from './../src/app.module.js';
import { OrderStatusConsumer } from './../src/notification/order-status.consumer.js';
import { PINO_LOGGER } from './../src/observability/tokens.js';

process.loadEnvFile('.env');

// The workers wait ten seconds for their active deliveries.
const WORKER_STOP_LIMIT_MS = 13_000;
const GATEWAY_STOP_LIMIT_MS = 2_000;

type Line = Record<string, unknown>;

/**
 * RabbitMQ answers no request on a connection that it blocks. Each worker
 * gets three deliveries. Publishing the event of the first one makes
 * RabbitMQ block the connection. The other two run after that. One waits
 * for a confirm that does not come, and one finishes without a publish.
 */
describe('stopping while RabbitMQ blocks publishers', () => {
  const sku = `E2E-${randomUUID().slice(0, 8).toUpperCase()}`;
  const inventoryLines: Line[] = [];
  const paymentLines: Line[] = [];
  let broker: ChannelModel;
  let channel: ConfirmChannel;
  let fixtureDb: DataSource;
  let inventoryApp: INestApplicationContext;
  let paymentApp: INestApplicationContext;
  let gatewayApp: NestExpressApplication;

  const loggerInto = (service: string, lines: Line[]) =>
    createPinoLogger(service, 'debug', {
      write: (line: string) => {
        lines.push(JSON.parse(line) as Line);
      },
    });

  const has = (lines: Line[], msg: string) =>
    lines.some((line) => line.msg === msg);

  const waitUntilBlocked = (lines: Line[]) =>
    vi.waitFor(
      () => expect(has(lines, 'rabbit blocked publishing')).toBe(true),
      { timeout: 10_000, interval: 50 },
    );

  beforeAll(async () => {
    inventoryApp = await Test.createTestingModule({
      imports: [InventoryAppModule],
    })
      .overrideProvider(INVENTORY_LOGGER)
      .useValue(loggerInto('inventory-worker', inventoryLines))
      .compile();
    await inventoryApp.init();

    paymentApp = await Test.createTestingModule({
      imports: [PaymentAppModule],
    })
      .overrideProvider(PAYMENT_LOGGER)
      .useValue(loggerInto('payment-worker', paymentLines))
      .compile();
    await paymentApp.init();

    gatewayApp = await Test.createTestingModule({
      imports: [GatewayAppModule],
    })
      .overrideProvider(PINO_LOGGER)
      .useValue(loggerInto('notification-gateway', []))
      .compile()
      .then((moduleFixture) =>
        moduleFixture.createNestApplication<NestExpressApplication>({
          bodyParser: false,
        }),
      );
    await gatewayApp.init();

    fixtureDb = new DataSource({
      ...inventoryApp.get(DataSource).options,
      entities: [],
    });
    await fixtureDb.initialize();
    await fixtureDb.query(
      'INSERT INTO stock_items (sku, available) VALUES ($1, 10)',
      [sku],
    );

    broker = await connectRabbit(readRabbitOptions((key) => process.env[key]));
    channel = await broker.createConfirmChannel();
    await assertTopology(channel);
    await channel.purgeQueue(ORDER_CREATED_QUEUE);
    await channel.purgeQueue(INVENTORY_RESERVED_QUEUE);
  });

  // rabbitmqctl starts an Erlang runtime for every call.
  afterAll(async () => {
    await clearMemoryAlarm();
    await fixtureDb.query('DELETE FROM orders WHERE sku = $1', [sku]);
    await fixtureDb.query('DELETE FROM stock_items WHERE sku = $1', [sku]);
    await fixtureDb.destroy();
    await channel.purgeQueue(ORDER_CREATED_QUEUE);
    await channel.purgeQueue(INVENTORY_RESERVED_QUEUE);
    await closeRabbit(broker);
  }, 30_000);

  const createOrder = async (
    status: string,
    userId: string | null,
  ): Promise<string> => {
    const id = randomUUID();
    await fixtureDb.query(
      'INSERT INTO orders (id, sku, quantity, user_id, status) VALUES ($1, $2, 1, $3, $4)',
      [id, sku, userId, status],
    );
    return id;
  };

  const statusOf = async (orderId: string): Promise<string | undefined> => {
    const rows: { status: string }[] = await fixtureDb.query(
      'SELECT status FROM orders WHERE id = $1',
      [orderId],
    );
    return rows[0]?.status;
  };

  const closesWithin = (app: INestApplicationContext, ms: number) =>
    Promise.race([app.close().then(() => true), sleep(ms, false)]);

  // Takes every message that is ready and returns the order ids in them.
  const takeOrderIds = async (queue: string): Promise<string[]> => {
    const orderIds: string[] = [];
    let message = await channel.get(queue, { noAck: true });
    while (message !== false) {
      const envelope = JSON.parse(message.content.toString('utf8')) as {
        data: { orderId: string };
      };
      orderIds.push(envelope.data.orderId);
      message = await channel.get(queue, { noAck: true });
    }
    return orderIds;
  };

  const waitForReturned = async (queue: string, orderId: string) => {
    const orderIds: string[] = [];
    await vi.waitFor(
      async () => {
        orderIds.push(...(await takeOrderIds(queue)));
        expect(orderIds).toContain(orderId);
      },
      { timeout: 10_000, interval: 100 },
    );
    return orderIds;
  };

  it('stops in time and gives back only the unfinished deliveries', async () => {
    // The inventory worker skips an order that is no longer PENDING, and
    // the payment worker sends no status for an order without an owner.
    const inventory = {
      first: await createOrder('PENDING', 'alice'),
      waiting: await createOrder('PENDING', 'alice'),
      finished: await createOrder('OUT_OF_STOCK', 'alice'),
    };
    const payment = {
      first: await createOrder('RESERVED', 'alice'),
      waiting: await createOrder('RESERVED', 'alice'),
      finished: await createOrder('RESERVED', null),
    };

    const inventoryRepository = inventoryApp.get(InventoryRepository);
    const reserve = inventoryRepository.reserve.bind(inventoryRepository);
    vi.spyOn(inventoryRepository, 'reserve').mockImplementation(
      async (orderId, ...rest) => {
        if (orderId !== inventory.first) {
          await waitUntilBlocked(inventoryLines);
        }
        return reserve(orderId, ...rest);
      },
    );
    const paymentRepository = paymentApp.get(PaymentRepository);
    const settle = paymentRepository.settle.bind(paymentRepository);
    vi.spyOn(paymentRepository, 'settle').mockImplementation(
      async (orderId, ...rest) => {
        if (orderId !== payment.first) {
          await waitUntilBlocked(paymentLines);
        }
        return settle(orderId, ...rest);
      },
    );

    for (const orderId of Object.values(inventory)) {
      await publishEvent(
        channel,
        OrderCreated.envelope({ orderId, sku, quantity: 1 }),
      );
    }
    for (const orderId of Object.values(payment)) {
      await publishEvent(
        channel,
        InventoryReserved.envelope({ orderId, sku, quantity: 1 }),
      );
    }

    await raiseMemoryAlarm();
    await inventoryApp.get(OrderCreatedConsumer).start();
    await paymentApp.get(InventoryReservedConsumer).start();
    await gatewayApp.get(OrderStatusConsumer).start();
    await vi.waitFor(
      async () => {
        expect(await statusOf(inventory.waiting)).toBe('RESERVED');
        expect(inventoryLines.some((line) => line.outcome === 'skipped')).toBe(
          true,
        );
        expect(await statusOf(payment.waiting)).toBe('CONFIRMED');
        expect(await statusOf(payment.finished)).toBe('CONFIRMED');
      },
      { timeout: 10_000, interval: 100 },
    );

    const [inventoryClosed, paymentClosed, gatewayClosed] = await Promise.all([
      closesWithin(inventoryApp, WORKER_STOP_LIMIT_MS),
      closesWithin(paymentApp, WORKER_STOP_LIMIT_MS),
      closesWithin(gatewayApp, GATEWAY_STOP_LIMIT_MS),
    ]);
    expect({ inventoryClosed, paymentClosed, gatewayClosed }).toEqual({
      inventoryClosed: true,
      paymentClosed: true,
      gatewayClosed: true,
    });

    // RabbitMQ reads the rest of a blocked connection, with the acks in it,
    // when the alarm ends.
    await clearMemoryAlarm();
    expect(
      await waitForReturned(ORDER_CREATED_QUEUE, inventory.waiting),
    ).not.toContain(inventory.finished);
    expect(
      await waitForReturned(INVENTORY_RESERVED_QUEUE, payment.waiting),
    ).not.toContain(payment.finished);
  }, 60_000);
});
