import type { NestExpressApplication } from '@nestjs/platform-express';
import { Test } from '@nestjs/testing';
import { TOKEN_ISSUER } from '@shopflow/auth';
import { createPinoLogger } from '@shopflow/common';
import { SignJWT } from 'jose';
import request from 'supertest';
import { io, type Socket as ClientSocket } from 'socket.io-client';
import { AppModule } from './../src/app.module.js';
import { OrderStatusGateway } from './../src/notification/order-status.gateway.js';
import { PINO_LOGGER } from './../src/observability/tokens.js';

process.loadEnvFile('.env');

// waitHandshake resolves with the first outcome the client observes. A
// handshake rejection surfaces as connect_error, never as connect.
const waitHandshake = (client: ClientSocket): Promise<string> =>
  new Promise((resolve) => {
    client.on('connect', () => resolve('connect'));
    client.on('connect_error', (error: Error) => resolve(error.message));
  });

// The client id only exists once the socket connected. Reaching this call
// after waitHandshake resolved to connect makes undefined a test bug.
const requireId = (client: ClientSocket): string => {
  if (client.id === undefined) {
    throw new Error('the socket never received an id');
  }
  return client.id;
};

describe('notification-gateway handshake', () => {
  let app: NestExpressApplication;
  let url: string;
  const clients: ClientSocket[] = [];

  beforeAll(async () => {
    const sink = {
      write: () => undefined,
    };
    app = await Test.createTestingModule({ imports: [AppModule] })
      .overrideProvider(PINO_LOGGER)
      .useValue(createPinoLogger('notification-gateway', 'debug', sink))
      .compile()
      .then((moduleFixture) =>
        moduleFixture.createNestApplication<NestExpressApplication>({
          bodyParser: false,
        }),
      );
    await app.init();
    // Port 0 lets the OS pick a free loopback port for the run.
    await app.listen(0, '127.0.0.1');
    const address = app.getHttpServer().address();
    const port =
      typeof address === 'object' && address !== null ? address.port : 0;
    url = `http://127.0.0.1:${port}`;
  });

  afterAll(async () => {
    for (const client of clients) {
      client.close();
    }
    await app.close();
  });

  const open = (auth?: { token: string }): ClientSocket => {
    const client = io(url, { auth, reconnection: false });
    clients.push(client);
    return client;
  };

  const userToken = (sub: string, expOffsetSeconds = 600): Promise<string> =>
    new SignJWT({})
      .setProtectedHeader({ alg: 'HS256' })
      .setIssuer(TOKEN_ISSUER)
      .setSubject(sub)
      .setExpirationTime(Math.floor(Date.now() / 1000) + expOffsetSeconds)
      .sign(new TextEncoder().encode(process.env.JWT_SECRET ?? ''));

  it('rejects a handshake without a token', async () => {
    const client = open();
    const outcome = await waitHandshake(client);

    expect(outcome).toBe('unauthorized');
    expect(client.connected).toBe(false);
  });

  it('rejects a token that fails verification', async () => {
    const client = open({ token: 'not-a-jwt' });
    const outcome = await waitHandshake(client);

    expect(outcome).toBe('unauthorized');
    expect(client.connected).toBe(false);
  });

  it('rejects an expired token with the same constant reason', async () => {
    const expired = await userToken('alice', -60);
    const client = open({ token: expired });
    const outcome = await waitHandshake(client);

    expect(outcome).toBe('unauthorized');
    expect(client.connected).toBe(false);
  });

  it('accepts a valid token and joins the socket to the user room', async () => {
    const token = await userToken('alice');
    const client = open({ token });
    const outcome = await waitHandshake(client);

    expect(outcome).toBe('connect');
    expect(client.connected).toBe(true);

    const server = app.get(OrderStatusGateway).server;
    expect(server).toBeDefined();
    const rooms = server!.of('/').adapter.rooms.get('user:alice');
    const clientId = requireId(client);
    await vi.waitFor(() => expect(rooms?.has(clientId)).toBe(true));
  });

  it('joins a second socket of the same user to the same room', async () => {
    const token = await userToken('bob');
    const first = open({ token });
    const second = open({ token });
    await waitHandshake(first);
    await waitHandshake(second);

    const server = app.get(OrderStatusGateway).server;
    const rooms = server!.of('/').adapter.rooms.get('user:bob');
    const firstId = requireId(first);
    const secondId = requireId(second);
    await vi.waitFor(() => {
      expect(rooms?.has(firstId)).toBe(true);
      expect(rooms?.has(secondId)).toBe(true);
    });
    expect(rooms?.size).toBe(2);
  });

  it('serves the demo page from GET /', async () => {
    const res = await request(app.getHttpServer()).get('/').expect(200);

    expect(res.headers['content-type']).toContain('text/html');
    // The client bundle comes from the Socket.IO server itself.
    expect(res.text).toContain('/socket.io/socket.io.js');
    expect(res.text).toContain('reconnection: false');
    // Event fields reach the page through textContent only.
    expect(res.text).not.toContain('innerHTML');
  });
});
