import type { ChannelModel, RecoveringChannelModel } from 'amqplib';
import {
  connectRabbitWithRecovery,
  readRabbitOptions,
  type BrokerState,
  type MessagingLogger,
} from '@shopflow/messaging';
import { startBrokerProxy, type BrokerProxy } from './broker-proxy.js';

// RECOVERY waits longer than testTimeout in vitest.config.e2e.ts allows. A
// test that uses it sets its own limit.
const RECOVERY = { timeout: 20_000, interval: 50 };

describe('connectRabbitWithRecovery against the compose RabbitMQ', () => {
  let proxy: BrokerProxy;
  let connection: RecoveringChannelModel | undefined;

  beforeAll(() => {
    process.loadEnvFile('.env');
  });

  beforeEach(async () => {
    proxy = await startBrokerProxy(Number(process.env.RABBITMQ_PORT));
  });

  afterEach(async () => {
    await connection?.close();
    connection = undefined;
    await proxy.cut();
  });

  async function connectWith(setup: (opened: ChannelModel) => Promise<void>) {
    const messages: string[] = [];
    const states: BrokerState[] = [];
    const record = (_: object, message: string) => messages.push(message);
    const logger: MessagingLogger = {
      info: record,
      warn: record,
      error: record,
    };
    connection = await connectRabbitWithRecovery(
      { ...readRabbitOptions((key) => process.env[key]), port: proxy.port },
      logger,
      { setup, changed: (state) => states.push(state) },
    );
    return { messages, states };
  }

  it('runs the setup on every new connection', async () => {
    const opened = new Set<ChannelModel>();
    const { messages, states } = await connectWith(async (model) => {
      opened.add(model);
    });
    expect(states).toEqual(['up']);

    await proxy.cut();
    await vi.waitFor(() => expect(states).toEqual(['up', 'down']), RECOVERY);
    await proxy.restore();
    await vi.waitFor(
      () => expect(states).toEqual(['up', 'down', 'up']),
      RECOVERY,
    );

    expect(opened.size).toBe(2);
    expect(messages[0]).toBe('rabbit connected');
    expect(messages[1]).toBe('rabbit connection lost');
    expect(messages.at(-1)).toBe('rabbit connected');
  }, 30_000);

  it('returns while the setup of the first connection is still waiting', async () => {
    const startedAt = performance.now();
    const { states } = await connectWith(() => new Promise(() => undefined));
    expect(performance.now() - startedAt).toBeLessThan(12_000);
    expect(states).toEqual([]);
  }, 20_000);

  it('tries again when the connection breaks during the setup', async () => {
    let attempts = 0;
    const { messages, states } = await connectWith(async (model) => {
      attempts += 1;
      if (attempts === 1) {
        // This setup finishes without an error of its own.
        const closed = new Promise((resolve) => model.once('close', resolve));
        await proxy.cut();
        await closed;
        await proxy.restore();
      }
    });

    expect(states).toEqual([]);
    await vi.waitFor(() => expect(states).toEqual(['up']), RECOVERY);
    expect(attempts).toBe(2);
    expect(messages).toEqual([
      'rabbit connect failed, retrying',
      'rabbit connected',
    ]);
  }, 30_000);
});
