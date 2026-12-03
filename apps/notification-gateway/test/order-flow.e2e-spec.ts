import type { NestExpressApplication } from '@nestjs/platform-express';
import type { INestApplicationContext } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import type { ChannelModel } from 'amqplib';
import { TOKEN_ISSUER } from '@shopflow/auth';
import { createPinoLogger } from '@shopflow/common';
import {
  closeRabbit,
  connectRabbit,
  readRabbitOptions,
} from '@shopflow/messaging';
import { randomUUID } from 'node:crypto';
import { SignJWT } from 'jose';
import request from 'supertest';
import { io, type Socket as ClientSocket } from 'socket.io-client';
import { DataSource } from 'typeorm';
import { OrderStatusConsumer } from './../src/notification/order-status.consumer.js';
import { PINO_LOGGER } from './../src/observability/tokens.js';
import { AppModule as GatewayAppModule } from './../src/app.module.js';
import { AppModule as OrderAppModule } from '../../order-service/src/app.module.js';
import { configureHttp } from '../../order-service/src/http/configure-http.js';
import { OrderEventPublisher } from '../../order-service/src/orders/order-event-publisher.js';
import { AppModule as InventoryAppModule } from '../../inventory-worker/src/app.module.js';
import { OrderCreatedConsumer } from '../../inventory-worker/src/inventory/order-created.consumer.js';
import { AppModule as PaymentAppModule } from '../../payment-worker/src/app.module.js';
import { InventoryReservedConsumer } from '../../payment-worker/src/payment/inventory-reserved.consumer.js';
import { SimulatedPayment } from '../../payment-worker/src/payment/simulated-payment.js';

process.loadEnvFile('.env');

interface ReceivedStatus {
  orderId: string;
  status: string;
  occurredAt: string;
}

const waitHandshake = (client: ClientSocket): Promise<string> =>
  new Promise((resolve) => {
    client.on('connect', () => resolve('connect'));
    client.on('connect_error', (error: Error) => resolve(error.message));
  });

const userToken = (sub: string): Promise<string> =>
  new SignJWT({})
    .setProtectedHeader({ alg: 'HS256' })
    .setIssuer(TOKEN_ISSUER)
    .setSubject(sub)
    .setExpirationTime(Math.floor(Date.now() / 1000) + 600)
    .sign(new TextEncoder().encode(process.env.JWT_SECRET ?? ''));

/**
 * The full order path in one suite: the REST app takes the order, the
 * inventory worker reserves it, the payment worker settles it, and the
 * gateway pushes both status events into the owner's room. All four boot
 * against the compose stack the other suites use.
 */
describe('order status events through the gateway', () => {
  let orderApp: NestExpressApplication;
  let inventoryApp: INestApplicationContext;
  let paymentApp: INestApplicationContext;
  let gatewayApp: NestExpressApplication;
  let fixtureDb: DataSource;
  let broker: ChannelModel;
  let gatewayUrl: string;
  const fixtures: string[] = [];
  const clients: ClientSocket[] = [];

  beforeAll(async () => {
    const silent = { write: () => undefined };

    orderApp = await Test.createTestingModule({
      imports: [OrderAppModule],
    })
      .overrideProvider(PINO_LOGGER)
      .useValue(createPinoLogger('order-service', 'info', silent))
      .compile()
      .then((moduleFixture) =>
        moduleFixture.createNestApplication<NestExpressApplication>({
          bodyParser: false,
        }),
      );
    configureHttp(orderApp);
    await orderApp.init();
    await orderApp.get(OrderEventPublisher).start();

    inventoryApp = await Test.createTestingModule({
      imports: [InventoryAppModule],
    })
      .overrideProvider(PINO_LOGGER)
      .useValue(createPinoLogger('inventory-worker', 'info', silent))
      .compile();
    await inventoryApp.init();
    await inventoryApp.get(OrderCreatedConsumer).start();

    paymentApp = await Test.createTestingModule({
      imports: [PaymentAppModule],
    })
      .overrideProvider(PINO_LOGGER)
      .useValue(createPinoLogger('payment-worker', 'info', silent))
      .overrideProvider(SimulatedPayment)
      .useValue(new SimulatedPayment({ delayMs: 0, fails: false }))
      .compile();
    await paymentApp.init();
    await paymentApp.get(InventoryReservedConsumer).start();

    gatewayApp = await Test.createTestingModule({
      imports: [GatewayAppModule],
    })
      .overrideProvider(PINO_LOGGER)
      .useValue(createPinoLogger('notification-gateway', 'info', silent))
      .compile()
      .then((moduleFixture) =>
        moduleFixture.createNestApplication<NestExpressApplication>({
          bodyParser: false,
        }),
      );
    await gatewayApp.init();
    await gatewayApp.get(OrderStatusConsumer).start();
    await gatewayApp.listen(0, '127.0.0.1');
    const address = gatewayApp.getHttpServer().address();
    const port =
      typeof address === 'object' && address !== null ? address.port : 0;
    gatewayUrl = `http://127.0.0.1:${port}`;

    fixtureDb = orderApp.get(DataSource);
    broker = await connectRabbit(readRabbitOptions((key) => process.env[key]));
  });

  afterAll(async () => {
    await fixtureDb.query('DELETE FROM orders WHERE sku = ANY($1)', [fixtures]);
    await fixtureDb.query('DELETE FROM stock_items WHERE sku = ANY($1)', [
      fixtures,
    ]);
    for (const client of clients) {
      client.close();
    }
    await closeRabbit(broker);
    await gatewayApp.close();
    await paymentApp.close();
    await inventoryApp.close();
    await orderApp.close();
  });

  const createStock = async (sku: string, available: number) => {
    await fixtureDb.query(
      'INSERT INTO stock_items (sku, available) VALUES ($1, $2)',
      [sku, available],
    );
    fixtures.push(sku);
  };

  const statusOf = async (orderId: string): Promise<string | undefined> => {
    const rows: { status: string }[] = await fixtureDb.query(
      'SELECT status FROM orders WHERE id = $1',
      [orderId],
    );
    return rows[0]?.status;
  };

  const connectClient = async (
    sub: string,
  ): Promise<{ client: ClientSocket; received: ReceivedStatus[] }> => {
    const client = io(gatewayUrl, {
      auth: { token: await userToken(sub) },
      reconnection: false,
    });
    clients.push(client);
    const received: ReceivedStatus[] = [];
    client.on('order.status', (payload: ReceivedStatus) => {
      received.push(payload);
    });
    const outcome = await waitHandshake(client);
    expect(outcome).toBe('connect');
    return { client, received };
  };

  const checkout = (body: object, token: string) =>
    request(orderApp.getHttpServer())
      .post('/orders')
      .set('Authorization', `Bearer ${token}`)
      .send(body);

  function nextSku(): string {
    return `E2E-${randomUUID().replaceAll('-', '').toUpperCase().slice(0, 8)}`;
  }

  it('gives every user their own two events in order', async () => {
    const sku = nextSku();
    await createStock(sku, 2);

    const alice = await connectClient('alice');
    const bob = await connectClient('bob');

    const aliceCheckout = await checkout(
      { sku, quantity: 1 },
      await userToken('alice'),
    ).expect(202);
    const aliceOrderId = aliceCheckout.body.id as string;
    const bobCheckout = await checkout(
      { sku, quantity: 1 },
      await userToken('bob'),
    ).expect(202);
    const bobOrderId = bobCheckout.body.id as string;

    // The settled statuses in the database are the marker both clients
    // wait on; nothing here sleeps on a fixed delay.
    await vi.waitFor(async () => {
      expect(await statusOf(aliceOrderId)).toBe('CONFIRMED');
      expect(await statusOf(bobOrderId)).toBe('CONFIRMED');
    });

    await vi.waitFor(() => {
      expect(alice.received).toEqual([
        {
          orderId: aliceOrderId,
          status: 'RESERVED',
          occurredAt: expect.any(String),
        },
        {
          orderId: aliceOrderId,
          status: 'CONFIRMED',
          occurredAt: expect.any(String),
        },
      ]);
      expect(bob.received).toEqual([
        {
          orderId: bobOrderId,
          status: 'RESERVED',
          occurredAt: expect.any(String),
        },
        {
          orderId: bobOrderId,
          status: 'CONFIRMED',
          occurredAt: expect.any(String),
        },
      ]);
    });
    // The payloads name the order, never the user: the room already did.
    expect(JSON.stringify(alice.received)).not.toContain('"alice');
    expect(JSON.stringify(bob.received)).not.toContain('"bob');
  });
});
