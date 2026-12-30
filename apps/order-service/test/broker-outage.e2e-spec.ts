import type { NestExpressApplication } from '@nestjs/platform-express';
import { Test } from '@nestjs/testing';
import type { Channel, ChannelModel } from 'amqplib';
import { TOKEN_ISSUER } from '@shopflow/auth';
import { createPinoLogger } from '@shopflow/common';
import { OrderCreated } from '@shopflow/contracts';
import {
  closeRabbit,
  connectRabbit,
  ORDER_CREATED_QUEUE,
  ORDERS_EXCHANGE,
  readRabbitOptions,
} from '@shopflow/messaging';
import { SignJWT } from 'jose';
import { randomUUID } from 'node:crypto';
import request from 'supertest';
import { DataSource } from 'typeorm';
import {
  startBrokerProxy,
  type BrokerProxy,
} from '../../../libs/messaging/test/broker-proxy.js';
import { AppModule } from './../src/app.module.js';
import { configureHttp } from './../src/http/configure-http.js';
import { PINO_LOGGER } from './../src/observability/tokens.js';
import { OrderEventPublisher } from './../src/orders/order-event-publisher.js';

// The backoff reaches seconds after a few attempts, and a loaded machine
// adds its own delay.
const RECOVERY = { timeout: 20_000, interval: 100 };
// Vitest ends a test after five seconds by default, before RECOVERY does.
const LIMIT = { timeout: 30_000 };

// The order service reaches the compose RabbitMQ through a proxy that the
// tests cut. The suite reads the queue on a direct connection.
describe('order-service without its broker', LIMIT, () => {
  const sku = `E2E-${randomUUID().slice(0, 8).toUpperCase()}`;
  const lines: Record<string, unknown>[] = [];
  let brokerPort: string | undefined;
  let proxy: BrokerProxy;
  let broker: ChannelModel;
  let queueChannel: Channel;
  let app: NestExpressApplication;
  let token: string;

  beforeAll(async () => {
    process.loadEnvFile('.env');
    broker = await connectRabbit(readRabbitOptions((key) => process.env[key]));
    queueChannel = await broker.createChannel();
    brokerPort = process.env.RABBITMQ_PORT;
    proxy = await startBrokerProxy(Number(brokerPort));
    process.env.RABBITMQ_PORT = String(proxy.port);

    token = await new SignJWT({})
      .setProtectedHeader({ alg: 'HS256' })
      .setIssuer(TOKEN_ISSUER)
      .setSubject('alice')
      .setExpirationTime('10m')
      .sign(new TextEncoder().encode(process.env.JWT_SECRET ?? ''));

    // The broker is out of reach for the whole boot.
    await proxy.cut();
    app = await createApp();
    await app
      .get(DataSource)
      .query('INSERT INTO stock_items (sku, available) VALUES ($1, 10)', [sku]);
  });

  afterAll(async () => {
    process.env.RABBITMQ_PORT = brokerPort;
    const dataSource = app.get(DataSource);
    await dataSource.query('DELETE FROM orders WHERE sku = $1', [sku]);
    await dataSource.query('DELETE FROM stock_items WHERE sku = $1', [sku]);
    await app.close();
    await proxy.cut();
    await queueChannel.purgeQueue(ORDER_CREATED_QUEUE);
    await closeRabbit(broker);
  });

  async function createApp(): Promise<NestExpressApplication> {
    const sink = {
      write: (line: string) => {
        lines.push(JSON.parse(line) as Record<string, unknown>);
      },
    };
    const moduleFixture = await Test.createTestingModule({
      imports: [AppModule],
    })
      .overrideProvider(PINO_LOGGER)
      .useValue(createPinoLogger('order-service', 'debug', sink))
      .compile();
    const created = moduleFixture.createNestApplication<NestExpressApplication>(
      {
        bodyParser: false,
      },
    );
    configureHttp(created);
    await created.init();
    await created.get(OrderEventPublisher).start();
    return created;
  }

  const checkout = () =>
    request(app.getHttpServer())
      .post('/orders')
      .set('Authorization', `Bearer ${token}`)
      .send({ sku, quantity: 1 });

  const readOrder = (id: string) =>
    request(app.getHttpServer())
      .get(`/orders/${id}`)
      .set('Authorization', `Bearer ${token}`);

  const health = () => request(app.getHttpServer()).get('/health');

  const countOrders = async () => {
    const rows: { count: number }[] = await app
      .get(DataSource)
      .query('SELECT count(*)::int AS count FROM orders WHERE sku = $1', [sku]);
    return rows[0].count;
  };

  const waitForOutage = () =>
    vi.waitFor(async () => {
      await health().expect(200, {
        status: 'degraded',
        database: 'up',
        broker: 'down',
      });
    }, RECOVERY);

  const waitForBroker = () =>
    vi.waitFor(async () => {
      await health().expect(200, {
        status: 'ok',
        database: 'up',
        broker: 'up',
      });
    }, RECOVERY);

  // Places an order and checks that its event reached the worker queue.
  const placeOrder = async (): Promise<string> => {
    await queueChannel.purgeQueue(ORDER_CREATED_QUEUE);
    const accepted = await checkout().expect(202);
    const id = (accepted.body as { id: string }).id;
    const message = await queueChannel.get(ORDER_CREATED_QUEUE, {
      noAck: true,
    });
    expect(message).not.toBe(false);
    if (message !== false) {
      expect(JSON.parse(message.content.toString('utf8'))).toMatchObject({
        data: { orderId: id },
      });
    }
    return id;
  };

  const expectRefusal = async () => {
    const before = await countOrders();
    const refused = await checkout().expect(503);
    expect(refused.body).toMatchObject({
      statusCode: 503,
      code: 'BROKER_UNAVAILABLE',
    });
    expect(await countOrders()).toBe(before);
  };

  it('starts without a broker, refuses orders and accepts them once it answers', async () => {
    await health().expect(200, {
      status: 'degraded',
      database: 'up',
      broker: 'down',
    });
    await readOrder(randomUUID()).expect(404);
    await expectRefusal();

    await proxy.restore();
    await waitForBroker();
    await placeOrder();
  });

  it('serves stored orders during an outage and reconnects each time', async () => {
    for (let outage = 0; outage < 2; outage++) {
      const id = await placeOrder();
      lines.length = 0;
      await proxy.cut();
      await waitForOutage();
      const stored = await readOrder(id).expect(200);
      expect(stored.body).toMatchObject({ id, status: 'PENDING' });
      await expectRefusal();
      expect(
        lines.filter((line) => line.msg === 'rabbit connection lost'),
      ).toHaveLength(1);

      await proxy.restore();
      await waitForBroker();
    }
    await placeOrder();
  });

  it('declares the topology again after the exchange disappeared', async () => {
    await queueChannel.deleteExchange(ORDERS_EXCHANGE);
    const failed = await checkout().expect(503);
    const { orderId } = failed.body as { orderId: string };
    expect(failed.body).toMatchObject({ code: 'ORDER_EVENT_NOT_PUBLISHED' });
    const stored = await readOrder(orderId).expect(200);
    expect(stored.body).toMatchObject({ id: orderId, status: 'PENDING' });

    await waitForBroker();
    await placeOrder();
  });

  it('reports the broker down as soon as its channel closed', async () => {
    const publisher = app.get(OrderEventPublisher);
    const envelope = OrderCreated.envelope({
      orderId: randomUUID(),
      sku,
      quantity: 1,
    });
    await queueChannel.deleteExchange(ORDERS_EXCHANGE);
    // Reads the state in the rejection handler. The connection is still
    // open there, and only the channel is gone.
    const state = await publisher
      .publish(envelope)
      .catch(() => publisher.brokerState);
    expect(state).toBe('down');

    await waitForBroker();
    await placeOrder();
  });

  it('answers when the broker does not confirm in time', async () => {
    proxy.stall();
    const unconfirmed = await checkout().expect(503);
    const { orderId } = unconfirmed.body as { orderId: string };
    expect(unconfirmed.body).toMatchObject({
      code: 'ORDER_EVENT_NOT_PUBLISHED',
    });
    await readOrder(orderId).expect(200);

    // The service notices the cut a moment later. Its old connection still
    // counts as up until then.
    await proxy.cut();
    await waitForOutage();
    await proxy.restore();
    await waitForBroker();
    await placeOrder();
  });

  it('shuts down while it waits for the next attempt', async () => {
    const second = await createApp();
    await proxy.cut();
    await vi.waitFor(() =>
      expect(second.get(OrderEventPublisher).brokerState).toBe('down'),
    );
    const startedAt = performance.now();
    await second.close();
    expect(performance.now() - startedAt).toBeLessThan(2000);
    await proxy.restore();
  });
});
