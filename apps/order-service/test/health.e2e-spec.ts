import type { NestExpressApplication } from '@nestjs/platform-express';
import { Test, TestingModule } from '@nestjs/testing';
import { createPinoLogger } from '@shopflow/common';
import request from 'supertest';
import { AppModule } from './../src/app.module.js';
import { configureHttp } from './../src/http/configure-http.js';
import { PINO_LOGGER } from './../src/observability/tokens.js';
import { OrderEventPublisher } from './../src/orders/order-event-publisher.js';

const UUID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

describe('GET /health against the compose stack', () => {
  let app: NestExpressApplication;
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
      .useValue(createPinoLogger('order-service', 'debug', sink))
      .compile();

    app = moduleFixture.createNestApplication<NestExpressApplication>({
      bodyParser: false,
    });
    configureHttp(app);
    await app.init();
    await app.get(OrderEventPublisher).start();
  });

  afterAll(async () => {
    await app.close();
  });

  beforeEach(() => {
    lines.length = 0;
  });

  it('returns 200 with the database and the broker up', () => {
    return request(app.getHttpServer())
      .get('/health')
      .expect(200, { status: 'ok', database: 'up', broker: 'up' });
  });

  it('tags every line of the request with a valid x-request-id', async () => {
    const res = await request(app.getHttpServer())
      .get('/health')
      .set('x-request-id', 'e2e-health-1')
      .expect(200);

    expect(res.headers['x-request-id']).toBe('e2e-health-1');
    const own = () => lines.filter((line) => line.reqId === 'e2e-health-1');
    await vi.waitFor(() => expect(own().at(-1)?.msg).toBe('request completed'));
    expect(own().map((line) => line.msg)).toEqual([
      'request started',
      'postgres.ping start',
      'postgres.ping done',
      'postgres.ping payload',
      'request completed',
    ]);
    expect(own().at(-1)).toMatchObject({
      method: 'GET',
      path: '/health',
      status: 200,
    });
  });

  it('replaces a malformed x-request-id with a UUID', async () => {
    const res = await request(app.getHttpServer())
      .get('/health')
      .set('x-request-id', 'bad id with spaces')
      .expect(200);

    expect(res.headers['x-request-id']).toMatch(UUID_PATTERN);
  });
});
