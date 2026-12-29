import type { NestExpressApplication } from '@nestjs/platform-express';
import { Test } from '@nestjs/testing';
import type { Channel, ChannelModel } from 'amqplib';
import { TOKEN_ISSUER } from '@shopflow/auth';
import { createPinoLogger } from '@shopflow/common';
import {
  closeRabbit,
  connectRabbit,
  ORDER_CREATED_QUEUE,
  readRabbitOptions,
} from '@shopflow/messaging';
import { SignJWT } from 'jose';
import { randomUUID } from 'node:crypto';
import request from 'supertest';
import { DataSource } from 'typeorm';
import {
  clearMemoryAlarm,
  raiseMemoryAlarm,
} from '../../../libs/messaging/test/broker-alarm.js';
import { AppModule } from './../src/app.module.js';
import { configureHttp } from './../src/http/configure-http.js';
import { PINO_LOGGER } from './../src/observability/tokens.js';
import { OrderEventPublisher } from './../src/orders/order-event-publisher.js';

const ALARM = { timeout: 15_000, interval: 100 };

describe('order-service while RabbitMQ blocks publishers', () => {
  const sku = `E2E-${randomUUID().slice(0, 8).toUpperCase()}`;
  const lines: Record<string, unknown>[] = [];
  let broker: ChannelModel;
  let queueChannel: Channel;
  let app: NestExpressApplication;
  let token: string;

  beforeAll(async () => {
    process.loadEnvFile('.env');
    broker = await connectRabbit(readRabbitOptions((key) => process.env[key]));
    queueChannel = await broker.createChannel();
    token = await new SignJWT({})
      .setProtectedHeader({ alg: 'HS256' })
      .setIssuer(TOKEN_ISSUER)
      .setSubject('alice')
      .setExpirationTime('10m')
      .sign(new TextEncoder().encode(process.env.JWT_SECRET ?? ''));
    app = await createApp();
    await app
      .get(DataSource)
      .query('INSERT INTO stock_items (sku, available) VALUES ($1, 10)', [sku]);
    await queueChannel.purgeQueue(ORDER_CREATED_QUEUE);
  });

  // rabbitmqctl starts an Erlang runtime for every call.
  afterEach(async () => {
    await clearMemoryAlarm();
  }, 30_000);

  afterAll(async () => {
    const dataSource = app.get(DataSource);
    await dataSource.query('DELETE FROM orders WHERE sku = $1', [sku]);
    await dataSource.query('DELETE FROM stock_items WHERE sku = $1', [sku]);
    await app.close();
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

  const checkout = (target = app) =>
    request(target.getHttpServer())
      .post('/orders')
      .set('Authorization', `Bearer ${token}`)
      .send({ sku, quantity: 1 });

  // RabbitMQ tells a connection about the alarm when it publishes. It may
  // still take and confirm that one message, and the answer is 202 then.
  const publishIntoAlarm = async (target: NestExpressApplication) => {
    const response = await checkout(target);
    expect([202, 503]).toContain(response.status);
  };

  const expectHealth = (status: string, state: string) =>
    vi.waitFor(async () => {
      await request(app.getHttpServer())
        .get('/health')
        .expect(200, { status, database: 'up', broker: state });
    }, ALARM);

  const countLines = (msg: string) =>
    lines.filter((line) => line.msg === msg).length;

  it('refuses orders and reports the block until the alarm ends', async () => {
    await checkout().expect(202);

    await raiseMemoryAlarm();
    await publishIntoAlarm(app);
    await expectHealth('degraded', 'blocked');
    const refused = await checkout().expect(503);
    expect(refused.body).toMatchObject({ code: 'BROKER_UNAVAILABLE' });
    expect(countLines('rabbit blocked publishing')).toBe(1);

    await clearMemoryAlarm();
    await expectHealth('ok', 'up');
    expect(countLines('rabbit unblocked publishing')).toBe(1);
    await checkout().expect(202);
  }, 45_000);

  it('starts and shuts down during the alarm', async () => {
    await raiseMemoryAlarm();
    const second = await createApp();
    expect(second.get(OrderEventPublisher).brokerState).toBe('up');

    await publishIntoAlarm(second);
    await vi.waitFor(() =>
      expect(second.get(OrderEventPublisher).brokerState).toBe('blocked'),
    );

    const startedAt = performance.now();
    await second.close();
    expect(performance.now() - startedAt).toBeLessThan(2000);
  }, 45_000);
});
