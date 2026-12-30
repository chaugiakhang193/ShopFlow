import type { Channel, ChannelModel } from 'amqplib';
import { EventEmitter } from 'node:events';
import {
  closeChannels,
  onConnectionLoss,
  onPublisherBlocked,
  type MessagingLogger,
} from './rabbit.js';

// amqplib reports a lost connection through the 'error' and 'close'
// events of the ChannelModel. A bare EventEmitter stands in for it and
// needs no broker.
function fakeConnection(): ChannelModel {
  return new EventEmitter() as unknown as ChannelModel;
}

function makeLogger() {
  const lines: Record<string, unknown>[] = [];
  const logger: MessagingLogger = {
    info: (obj, msg) => lines.push({ ...obj, msg }),
    warn: (obj, msg) => lines.push({ ...obj, msg }),
    error: (obj, msg) => lines.push({ ...obj, msg }),
  };
  return { lines, logger };
}

describe('onConnectionLoss', () => {
  it('logs an error followed by close once and exits with 1', () => {
    const connection = fakeConnection();
    const { lines, logger } = makeLogger();
    const exit = vi.fn();
    onConnectionLoss(connection, logger, exit);

    const error = new Error('Connection closed: 320 (CONNECTION-FORCED)');
    connection.emit('error', error);
    connection.emit('close', error);

    expect(lines).toHaveLength(1);
    expect(lines[0]).toMatchObject({
      msg: 'rabbit connection lost',
      err: error,
    });
    expect(exit).toHaveBeenCalledTimes(1);
    expect(exit).toHaveBeenCalledWith(1);
  });

  it('treats a close the app did not start as a loss', () => {
    const connection = fakeConnection();
    const { lines, logger } = makeLogger();
    const exit = vi.fn();
    onConnectionLoss(connection, logger, exit);

    connection.emit('close');

    expect(lines).toHaveLength(1);
    expect(lines[0]).toMatchObject({ msg: 'rabbit connection lost' });
    expect(exit).toHaveBeenCalledWith(1);
  });
});

describe('onPublisherBlocked', () => {
  it('logs both ends of a block and passes the state on', () => {
    const connection = fakeConnection();
    const { lines, logger } = makeLogger();
    const changed = vi.fn();
    onPublisherBlocked(connection, logger, changed);

    connection.emit('blocked', 'low on memory');
    connection.emit('unblocked');

    expect(lines).toEqual([
      { reason: 'low on memory', msg: 'rabbit blocked publishing' },
      { msg: 'rabbit unblocked publishing' },
    ]);
    expect(changed.mock.calls).toEqual([[true], [false]]);
  });
});

describe('closeChannels', () => {
  function setUp() {
    const connection = fakeConnection();
    const { lines, logger } = makeLogger();
    onPublisherBlocked(connection, logger);
    const first = { close: vi.fn(async () => undefined) };
    const second = { close: vi.fn(async () => undefined) };
    const channels = [first, second] as unknown as Channel[];
    const close = () => closeChannels(connection, channels, logger);
    return { connection, lines, first, second, close };
  }

  it('goes on after a channel that fails to close', async () => {
    const { lines, first, second, close } = setUp();
    const error = new Error('Channel closed');
    first.close.mockRejectedValue(error);

    await close();

    expect(second.close).toHaveBeenCalledTimes(1);
    expect(lines).toEqual([{ err: error, msg: 'rabbit channel close failed' }]);
  });

  it('closes no channel during a block', async () => {
    const { connection, first, second, close } = setUp();
    connection.emit('blocked', 'low on memory');

    await close();

    expect(first.close).not.toHaveBeenCalled();
    expect(second.close).not.toHaveBeenCalled();
  });

  it('stops waiting for a channel when a block starts', async () => {
    const { connection, first, second, close } = setUp();
    first.close.mockReturnValue(new Promise(() => undefined));

    const closed = close();
    connection.emit('blocked', 'low on memory');
    await closed;

    expect(first.close).toHaveBeenCalledTimes(1);
    expect(second.close).not.toHaveBeenCalled();
  });

  it.each(['unblocked', 'disconnect'])(
    'closes the channels after a block that ended with %s',
    async (end) => {
      const { connection, first, second, close } = setUp();
      connection.emit('blocked', 'low on memory');
      connection.emit(end);

      await close();

      expect(first.close).toHaveBeenCalledTimes(1);
      expect(second.close).toHaveBeenCalledTimes(1);
    },
  );
});
