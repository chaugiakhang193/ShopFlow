import type { ConfigService } from '@nestjs/config';
import type { ChannelModel, RecoveringChannelModel } from 'amqplib';
import {
  assertTopology,
  connectRabbitWithRecovery,
  type RecoveryHandlers,
} from '@shopflow/messaging';
import { EventEmitter } from 'node:events';
import type { Logger } from 'pino';
import { OrderEventPublisher } from './order-event-publisher.js';

vi.mock('@shopflow/messaging', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@shopflow/messaging')>()),
  assertTopology: vi.fn(),
  connectRabbitWithRecovery: vi.fn(),
  readRabbitOptions: vi.fn(),
}));

/** Starts a publisher and returns the handlers that amqplib would call. */
async function startPublisher() {
  let handlers: RecoveryHandlers | undefined;
  vi.mocked(connectRabbitWithRecovery).mockImplementation(
    async (_options, _logger, given) => {
      handlers = given;
      return {} as RecoveringChannelModel;
    },
  );
  const publisher = new OrderEventPublisher(
    {} as ConfigService,
    { warn: vi.fn() } as unknown as Logger,
  );
  await publisher.start();
  if (handlers === undefined) {
    throw new Error('the publisher passed no handlers');
  }
  return { publisher, handlers };
}

function fakeConnection() {
  const channel = new EventEmitter();
  const connection = {
    createConfirmChannel: async () => channel,
    close: vi.fn(async () => undefined),
  };
  return { channel, connection: connection as unknown as ChannelModel };
}

describe('OrderEventPublisher', () => {
  it('stays down without its channel when a block ends', async () => {
    const { publisher, handlers } = await startPublisher();
    const { channel, connection } = fakeConnection();
    await handlers.setup(connection);
    handlers.changed('up');
    expect(publisher.brokerState).toBe('up');

    handlers.changed('blocked');
    channel.emit('close');
    handlers.changed('up');
    expect(publisher.brokerState).toBe('down');
  });

  it('keeps the channel of the next connection when the old one closes late', async () => {
    const { publisher, handlers } = await startPublisher();
    const old = fakeConnection();
    await handlers.setup(old.connection);
    handlers.changed('up');
    handlers.changed('down');

    await handlers.setup(fakeConnection().connection);
    expect(publisher.brokerState).toBe('down');
    handlers.changed('up');
    old.channel.emit('close');
    expect(publisher.brokerState).toBe('up');
  });

  it('notices a channel that closes with the last answer of its setup', async () => {
    const { publisher, handlers } = await startPublisher();
    const { channel, connection } = fakeConnection();
    // amqplib handles frames that arrive together in one go. The close
    // comes before the code that waited for the answer runs.
    vi.mocked(assertTopology).mockImplementationOnce(async () => {
      await Promise.resolve();
      channel.emit('close');
    });
    await handlers.setup(connection);
    handlers.changed('up');
    expect(publisher.brokerState).toBe('down');
  });
});
